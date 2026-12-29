// Package process finishes payments with a Temporal workflow, which carries on
// from where it stopped if the worker crashes.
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

// PaymentWorkflow asks the bank, then moves the held money.
//
// There is no limit on retries. If the bank is unreachable the result is
// unknown, so giving up and returning the money could be wrong.
func PaymentWorkflow(ctx workflow.Context, paymentID int64) error {
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: stepTimeout,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval:    200 * time.Millisecond,
			BackoffCoefficient: 1.5,
			MaximumInterval:    30 * time.Second,
		},
	})

	var steps *Steps
	var result bank.Result
	if err := workflow.ExecuteActivity(ctx, steps.AskBank, paymentID).Get(ctx, &result); err != nil {
		return err
	}
	if result.Approved {
		return workflow.ExecuteActivity(ctx, steps.Settle, paymentID, result.TransferID).Get(ctx, nil)
	}
	return workflow.ExecuteActivity(ctx, steps.Release, paymentID, result.TransferID).Get(ctx, nil)
}

// Steps are the workflow's activities. A crash can make any of them run twice,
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
	result, err := s.Bank.Transfer(ctx, fmt.Sprintf("payment-%d", p.ID), p.Amount)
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

func stopIfFinal(err error) error {
	if errors.Is(err, payments.ErrAlreadyFinished) {
		return stop(err)
	}
	return err
}

// stop fails the workflow at once. The payment stays pending with its money
// held, so a person can look into it.
func stop(err error) error {
	return temporal.NewNonRetryableApplicationError(err.Error(), "NeedsAttention", err)
}

// Starter starts one workflow per payment.
type Starter struct {
	Client client.Client
	Queue  string
}

// Start does nothing if the payment's workflow was already started.
func (s Starter) Start(ctx context.Context, paymentID int64) error {
	_, err := s.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		ID:                    fmt.Sprintf("%s-%d", s.Queue, paymentID),
		TaskQueue:             s.Queue,
		WorkflowIDReusePolicy: enumspb.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE,
	}, PaymentWorkflow, paymentID)
	var started *serviceerror.WorkflowExecutionAlreadyStarted
	if errors.As(err, &started) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("start workflow: %w", err)
	}
	return nil
}
