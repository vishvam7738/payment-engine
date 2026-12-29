// Package process finishes payments and refunds with Temporal workflows, which
// carry on from where they stopped if the worker crashes.
package process

import (
	"context"
	"errors"
	"fmt"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/vishvam7738/payment-engine/internal/bank"
	"github.com/vishvam7738/payment-engine/internal/payments"
)

// stepTimeout is how long Temporal waits for one attempt at a step. After a
// crash, the step runs again once this time is up. It must be longer than the
// bank client's own timeout.
const stepTimeout = 5 * time.Second

// PaymentWorkflow finishes one payment.
func PaymentWorkflow(ctx workflow.Context, paymentID int64) error {
	var steps *Steps
	return askThenMove(ctx, paymentID, steps.AskBank, steps.Settle, steps.Release)
}

// RefundWorkflow finishes one refund.
func RefundWorkflow(ctx workflow.Context, refundID int64) error {
	var steps *Steps
	return askThenMove(ctx, refundID, steps.AskBankForRefund, steps.SettleRefund, steps.ReleaseRefund)
}

type (
	askStep  = func(ctx context.Context, id int64) (bank.Result, error)
	moveStep = func(ctx context.Context, id int64, bankTransferID string) error
)

// askThenMove asks the bank, then moves the held money.
//
// There is no limit on retries. If the bank is unreachable the result is
// unknown, so giving up and returning the money could be wrong.
func askThenMove(ctx workflow.Context, id int64, ask askStep, settle, release moveStep) error {
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: stepTimeout,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval:    200 * time.Millisecond,
			BackoffCoefficient: 1.5,
			MaximumInterval:    30 * time.Second,
		},
	})

	var result bank.Result
	if err := workflow.ExecuteActivity(ctx, ask, id).Get(ctx, &result); err != nil {
		return err
	}
	move := release
	if result.Approved {
		move = settle
	}
	return workflow.ExecuteActivity(ctx, move, id, result.TransferID).Get(ctx, nil)
}

// Steps are the workflows' activities. A crash can make any of them run twice,
// so each one is safe to repeat.
type Steps struct {
	Payments *payments.Service
	Bank     *bank.Client
}

// AskBank sends the payment to the bank. The reference is the same on every
// attempt, so the bank moves the money at most once.
func (s *Steps) AskBank(ctx context.Context, paymentID int64) (bank.Result, error) {
	p, err := s.Payments.Get(ctx, paymentID)
	if err != nil {
		return bank.Result{}, err
	}
	return s.transfer(ctx, fmt.Sprintf("payment-%d", p.ID), p.Amount)
}

// AskBankForRefund is AskBank for a refund.
func (s *Steps) AskBankForRefund(ctx context.Context, refundID int64) (bank.Result, error) {
	r, err := s.Payments.GetRefund(ctx, refundID)
	if err != nil {
		return bank.Result{}, err
	}
	return s.transfer(ctx, fmt.Sprintf("refund-%d", r.ID), r.Amount)
}

func (s *Steps) transfer(ctx context.Context, reference string, amount int64) (bank.Result, error) {
	result, err := s.Bank.Transfer(ctx, reference, amount)
	if errors.Is(err, bank.ErrRejected) {
		return bank.Result{}, stop(err)
	}
	return result, err
}

func (s *Steps) Settle(ctx context.Context, paymentID int64, bankTransferID string) error {
	return stopIfFinal(s.Payments.Settle(ctx, paymentID, bankTransferID))
}

func (s *Steps) Release(ctx context.Context, paymentID int64, bankTransferID string) error {
	return stopIfFinal(s.Payments.Release(ctx, paymentID, bankTransferID))
}

func (s *Steps) SettleRefund(ctx context.Context, refundID int64, bankTransferID string) error {
	return stopIfFinal(s.Payments.SettleRefund(ctx, refundID, bankTransferID))
}

func (s *Steps) ReleaseRefund(ctx context.Context, refundID int64, bankTransferID string) error {
	return stopIfFinal(s.Payments.ReleaseRefund(ctx, refundID, bankTransferID))
}

func stopIfFinal(err error) error {
	if errors.Is(err, payments.ErrAlreadyFinished) {
		return stop(err)
	}
	return err
}

// stop fails the workflow at once. The payment or refund stays pending with its
// money held, so a person can look into it.
func stop(err error) error {
	return temporal.NewNonRetryableApplicationError(err.Error(), "NeedsAttention", err)
}

// Starter starts one workflow per payment and one per refund.
type Starter struct {
	Client client.Client
	Queue  string
}

func (s Starter) StartPayment(ctx context.Context, id int64) error {
	return s.start(ctx, PaymentWorkflow, fmt.Sprintf("%s-%d", s.Queue, id), id)
}

func (s Starter) StartRefund(ctx context.Context, id int64) error {
	return s.start(ctx, RefundWorkflow, fmt.Sprintf("%s-refund-%d", s.Queue, id), id)
}

// start does nothing if a workflow with this ID was already started.
func (s Starter) start(ctx context.Context, run func(workflow.Context, int64) error, workflowID string, id int64) error {
	_, err := s.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		ID:                    workflowID,
		TaskQueue:             s.Queue,
		WorkflowIDReusePolicy: enumspb.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE,
	}, run, id)
	var started *serviceerror.WorkflowExecutionAlreadyStarted
	if errors.As(err, &started) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("start workflow: %w", err)
	}
	return nil
}
