package appserver

import (
	"context"
	"fmt"
	"strings"
)

// TurnResult captures the most useful result of waiting for a turn.
type TurnResult struct {
	ThreadID string
	Turn     Turn
	Output   string
}

// ReviewResult captures the useful output of waiting for a review run.
//
// When review output arrives via an `exitedReviewMode` item before the turn
// fully completes, Turn remains nil and Output still contains the final review
// text.
type ReviewResult struct {
	ThreadID string
	TurnID   string
	Turn     *Turn
	Output   string
}

// TurnFailureError reports a non-successful completed turn.
type TurnFailureError struct {
	ThreadID string
	Turn     Turn
}

func (e *TurnFailureError) Error() string {
	if e == nil {
		return ""
	}
	switch e.Turn.Status {
	case TurnStatusFailed:
		if e.Turn.Error != nil && strings.TrimSpace(e.Turn.Error.Message) != "" {
			return fmt.Sprintf("turn failed: %s", strings.TrimSpace(e.Turn.Error.Message))
		}
		return "turn failed"
	case TurnStatusInterrupted:
		return "turn interrupted"
	default:
		return fmt.Sprintf("turn ended with status %q", e.Turn.Status)
	}
}

// RunParams describes a single initialize -> thread/start -> turn/start run.
type RunParams struct {
	Initialize *InitializeParams
	Thread     ThreadStartParams
	Turn       TurnStartParams
}

// RunResult captures the start responses and final turn result for a run.
type RunResult struct {
	Initialize *InitializeResponse
	Thread     ThreadStartResponse
	TurnStart  TurnStartResponse
	Completion TurnResult
}

// WaitForTurn consumes notifications until the target turn completes.
//
// WaitForTurn reads from the same notification stream exposed by Notifications.
// Do not consume Notifications concurrently while using this helper on the same
// Client. It works for turns started with either turn/start or review/start.
func (c *Client) WaitForTurn(ctx context.Context, threadID, turnID string) (TurnResult, error) {
	var (
		result       TurnResult
		builder      strings.Builder
		finalMessage string
		lastError    *TurnError
	)

	for {
		select {
		case <-ctx.Done():
			return result, ctx.Err()
		case notification, ok := <-c.notifications:
			if !ok {
				return result, c.errOrClosed()
			}

			switch notification.Method {
			case NotificationAgentMessageDelta:
				var delta AgentMessageDeltaNotification
				if err := notification.Decode(&delta); err != nil {
					return result, fmt.Errorf("decode %s: %w", notification.Method, err)
				}
				if delta.ThreadID == threadID && delta.TurnID == turnID {
					builder.WriteString(delta.Delta)
				}
			case NotificationItemCompleted:
				var item ItemCompletedNotification
				if err := notification.Decode(&item); err != nil {
					return result, fmt.Errorf("decode %s: %w", notification.Method, err)
				}
				if item.ThreadID != threadID || item.TurnID != turnID {
					continue
				}
				switch {
				case item.Item.Type == ItemTypeAgentMessage && item.Item.Text != "":
					finalMessage = item.Item.Text
				case item.Item.Type == ItemTypeExitedReviewMode && item.Item.Review != "":
					finalMessage = item.Item.Review
				}
			case NotificationError:
				var event ErrorNotification
				if err := notification.Decode(&event); err != nil {
					return result, fmt.Errorf("decode %s: %w", notification.Method, err)
				}
				if event.ThreadID == threadID && event.TurnID == turnID {
					copy := event.Error
					lastError = &copy
				}
			case NotificationTurnCompleted:
				var completion TurnCompletedNotification
				if err := notification.Decode(&completion); err != nil {
					return result, fmt.Errorf("decode %s: %w", notification.Method, err)
				}
				if completion.ThreadID != threadID || completion.Turn.ID != turnID {
					continue
				}

				if finalMessage == "" {
					finalMessage = builder.String()
				}
				result = TurnResult{
					ThreadID: completion.ThreadID,
					Turn:     completion.Turn,
					Output:   finalMessage,
				}
				if result.Turn.Error == nil && lastError != nil {
					result.Turn.Error = lastError
				}

				if completion.Turn.Status == TurnStatusCompleted {
					return result, nil
				}
				return result, &TurnFailureError{
					ThreadID: completion.ThreadID,
					Turn:     result.Turn,
				}
			}
		}
	}
}

// WaitForReview consumes notifications until a review output item arrives or
// the review turn fully completes.
//
// WaitForReview reads from the same notification stream exposed by
// Notifications. Do not consume Notifications concurrently while using this
// helper on the same Client.
func (c *Client) WaitForReview(ctx context.Context, threadID, turnID string) (ReviewResult, error) {
	result := ReviewResult{
		ThreadID: threadID,
		TurnID:   turnID,
	}

	var (
		builder      strings.Builder
		finalMessage string
		lastError    *TurnError
	)

	for {
		select {
		case <-ctx.Done():
			return result, ctx.Err()
		case notification, ok := <-c.notifications:
			if !ok {
				return result, c.errOrClosed()
			}

			switch notification.Method {
			case NotificationAgentMessageDelta:
				var delta AgentMessageDeltaNotification
				if err := notification.Decode(&delta); err != nil {
					return result, fmt.Errorf("decode %s: %w", notification.Method, err)
				}
				if delta.ThreadID == threadID && delta.TurnID == turnID {
					builder.WriteString(delta.Delta)
				}
			case NotificationItemCompleted:
				var item ItemCompletedNotification
				if err := notification.Decode(&item); err != nil {
					return result, fmt.Errorf("decode %s: %w", notification.Method, err)
				}
				if item.ThreadID != threadID || item.TurnID != turnID {
					continue
				}

				switch {
				case item.Item.Type == ItemTypeExitedReviewMode && item.Item.Review != "":
					result.Output = item.Item.Review
					return result, nil
				case item.Item.Type == ItemTypeAgentMessage && item.Item.Text != "":
					finalMessage = item.Item.Text
				}
			case NotificationError:
				var event ErrorNotification
				if err := notification.Decode(&event); err != nil {
					return result, fmt.Errorf("decode %s: %w", notification.Method, err)
				}
				if event.ThreadID == threadID && event.TurnID == turnID {
					copy := event.Error
					lastError = &copy
				}
			case NotificationTurnCompleted:
				var completion TurnCompletedNotification
				if err := notification.Decode(&completion); err != nil {
					return result, fmt.Errorf("decode %s: %w", notification.Method, err)
				}
				if completion.ThreadID != threadID || completion.Turn.ID != turnID {
					continue
				}

				completedTurn := completion.Turn
				if completedTurn.Error == nil && lastError != nil {
					completedTurn.Error = lastError
				}

				if finalMessage == "" {
					finalMessage = builder.String()
				}

				result.Turn = &completedTurn
				result.Output = finalMessage

				if completedTurn.Status == TurnStatusCompleted {
					return result, nil
				}
				return result, &TurnFailureError{
					ThreadID: completion.ThreadID,
					Turn:     completedTurn,
				}
			}
		}
	}
}

// Run executes a full initialize -> thread/start -> turn/start flow.
func (c *Client) Run(ctx context.Context, params RunParams) (RunResult, error) {
	var result RunResult

	if params.Initialize != nil {
		initialize, err := c.Initialize(ctx, *params.Initialize)
		if err != nil {
			return result, err
		}
		if err := c.Initialized(); err != nil {
			return result, err
		}
		result.Initialize = initialize
	}

	thread, err := c.ThreadStart(ctx, params.Thread)
	if err != nil {
		return result, err
	}
	result.Thread = *thread

	turnParams := params.Turn
	turnParams.ThreadID = thread.Thread.ID
	if len(turnParams.Input) == 0 {
		return result, fmt.Errorf("turn input is required")
	}

	turnStart, err := c.TurnStart(ctx, turnParams)
	if err != nil {
		return result, err
	}
	result.TurnStart = *turnStart

	completion, err := c.WaitForTurn(ctx, thread.Thread.ID, turnStart.Turn.ID)
	result.Completion = completion
	if err != nil {
		return result, err
	}

	return result, nil
}
