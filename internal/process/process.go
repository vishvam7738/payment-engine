// Package process finishes payments and refunds with Temporal workflows, which
// carry on from where they stopped if the worker crashes.
package process

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"slices"
	"time"

	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/vishvam7738/payment-engine/internal/bank"
	"github.com/vishvam7738/payment-engine/internal/payments"
)

const (
	// stepTimeout is how long one attempt at a step may take. It must be longer
	// than the bank client's own timeout.
	stepTimeout = 5 * time.Second
	// takeOverTime is how long Temporal waits for a silent worker before it gives
	// the payment to another one.
	takeOverTime = 5 * time.Second
	startTimeout = 5 * time.Second
	quickTries   = 3
)

// PaymentsWorkflow finishes a group of payments.
func PaymentsWorkflow(ctx workflow.Context, ids []int64) error {
	var steps *Steps
	return finishAll(ctx, ids, steps.AskBank, steps.Settle, steps.Release)
}

// RefundsWorkflow finishes a group of refunds.
func RefundsWorkflow(ctx workflow.Context, ids []int64) error {
	var steps *Steps
	return finishAll(ctx, ids, steps.AskBankForRefund, steps.SettleRefund, steps.ReleaseRefund)
}

type (
	askStep  = func(ctx context.Context, id int64) (bank.Result, error)
	moveStep = func(ctx context.Context, id int64, bankTransferID string) error
)

// finishAll finishes every payment of a group at the same time. They share a
// workflow only because workflows are what Temporal is slow at. None of them waits
// for another one.
func finishAll(ctx workflow.Context, ids []int64, ask askStep, settle, release moveStep) error {
	var failed []error
	group := workflow.NewWaitGroup(ctx)
	for _, id := range ids {
		group.Add(1)
		workflow.Go(ctx, func(ctx workflow.Context) {
			defer group.Done()
			if err := askThenMove(ctx, id, ask, settle, release); err != nil {
				failed = append(failed, fmt.Errorf("%d: %w", id, err))
			}
		})
	}
	group.Wait(ctx)
	if len(failed) > 0 {
		return needsAttention(errors.Join(failed...))
	}
	return nil
}

// askThenMove asks the bank, then moves the held money.
func askThenMove(ctx workflow.Context, id int64, ask askStep, settle, release moveStep) error {
	var result bank.Result
	if err := runStep(ctx, &result, ask, id); err != nil {
		return err
	}
	move := release
	if result.Approved {
		move = settle
	}
	return runStep(ctx, nil, move, id, result.TransferID)
}

// runStep tries a step a few times inside the worker. Temporal saves only the
// result, which makes a payment much cheaper than when it saves every attempt.
//
// If that does not work, Temporal takes over and there is no limit on retries.
// If the bank is unreachable the result is unknown, so giving up and returning
// the money could be wrong.
func runStep(ctx workflow.Context, result, step any, args ...any) error {
	retries := temporal.RetryPolicy{
		InitialInterval:    200 * time.Millisecond,
		BackoffCoefficient: 1.5,
		MaximumInterval:    30 * time.Second,
	}
	quick := retries
	quick.MaximumAttempts = quickTries
	err := workflow.ExecuteLocalActivity(workflow.WithLocalActivityOptions(ctx, workflow.LocalActivityOptions{
		StartToCloseTimeout:    stepTimeout,
		ScheduleToCloseTimeout: quickTries * stepTimeout, // all tries together
		RetryPolicy:            &quick,
	}), step, args...).Get(ctx, result)

	var failure *temporal.ApplicationError
	if err == nil || errors.As(err, &failure) && failure.NonRetryable() {
		return err
	}
	return workflow.ExecuteActivity(workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: stepTimeout,
		RetryPolicy:         &retries,
	}), step, args...).Get(ctx, result)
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
		return bank.Result{}, needsAttention(err)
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
		return needsAttention(err)
	}
	return err
}

// needsAttention is an error that trying again cannot fix. The payment or refund
// stays pending with its money held, and its workflow fails, so a person can look
// into it.
func needsAttention(err error) error {
	return temporal.NewNonRetryableApplicationError(err.Error(), "NeedsAttention", err)
}

// Starter starts one workflow for each group of payments or refunds.
type Starter struct {
	Client client.Client
	Queue  string
}

func (s Starter) StartPayments(ctx context.Context, ids []int64) error {
	return s.start(ctx, PaymentsWorkflow, "payment", ids)
}

func (s Starter) StartRefunds(ctx context.Context, ids []int64) error {
	return s.start(ctx, RefundsWorkflow, "refund", ids)
}

func (s Starter) start(ctx context.Context, run func(workflow.Context, []int64) error, kind string, ids []int64) error {
	ctx, cancel := context.WithTimeout(ctx, startTimeout)
	defer cancel()
	// The random part is for a group that is started twice.
	name := fmt.Sprintf("%s-%s-%d-%s", s.Queue, kind, slices.Min(ids), rand.Text()[:6])
	_, err := s.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		ID:                  name,
		TaskQueue:           s.Queue,
		WorkflowTaskTimeout: takeOverTime,
		EnableEagerStart:    true, // this worker can begin without asking Temporal for work
	}, run, ids)
	if err != nil {
		return fmt.Errorf("start workflow: %w", err)
	}
	return nil
}
