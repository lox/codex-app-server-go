package appserver

import "encoding/json"

const (
	// MethodInitialize initializes the app-server connection.
	MethodInitialize = "initialize"
	// MethodThreadStart starts a new thread.
	MethodThreadStart = "thread/start"
	// MethodReviewStart starts a review turn in a thread.
	MethodReviewStart = "review/start"
	// MethodTurnStart starts a new turn in a thread.
	MethodTurnStart = "turn/start"
)

const (
	// NotificationInitialized acknowledges initialization.
	NotificationInitialized = "initialized"
	// NotificationError reports a turn-scoped error.
	NotificationError = "error"
	// NotificationThreadStarted reports a thread creation event.
	NotificationThreadStarted = "thread/started"
	// NotificationTurnStarted reports a turn creation event.
	NotificationTurnStarted = "turn/started"
	// NotificationTurnCompleted reports that a turn finished.
	NotificationTurnCompleted = "turn/completed"
	// NotificationItemStarted reports that an item started.
	NotificationItemStarted = "item/started"
	// NotificationItemCompleted reports that an item finished.
	NotificationItemCompleted = "item/completed"
	// NotificationAgentMessageDelta streams agent text output.
	NotificationAgentMessageDelta = "item/agentMessage/delta"
)

const (
	// ItemTypeUserMessage is a user-authored thread item.
	ItemTypeUserMessage = "userMessage"
	// ItemTypeAgentMessage is an assistant-authored thread item.
	ItemTypeAgentMessage = "agentMessage"
	// ItemTypeEnteredReviewMode marks the start of a review run.
	ItemTypeEnteredReviewMode = "enteredReviewMode"
	// ItemTypeExitedReviewMode marks the end of a review run.
	ItemTypeExitedReviewMode = "exitedReviewMode"
	// ItemTypePlan is a plan thread item.
	ItemTypePlan = "plan"
	// ItemTypeReasoning is a reasoning thread item.
	ItemTypeReasoning = "reasoning"
)

const (
	// InputTypeText is a plain text user input item.
	InputTypeText = "text"
	// InputTypeImage is a remote image user input item.
	InputTypeImage = "image"
	// InputTypeLocalImage is a local image user input item.
	InputTypeLocalImage = "localImage"
	// InputTypeSkill is a skill reference user input item.
	InputTypeSkill = "skill"
	// InputTypeMention is a mention reference user input item.
	InputTypeMention = "mention"
)

// AskForApproval defines when Codex should stop for approval.
type AskForApproval string

const (
	ApprovalUntrusted AskForApproval = "untrusted"
	ApprovalOnFailure AskForApproval = "on-failure"
	ApprovalOnRequest AskForApproval = "on-request"
	ApprovalNever     AskForApproval = "never"
)

// SandboxMode defines the top-level sandbox mode used when starting a thread.
type SandboxMode string

const (
	SandboxReadOnly         SandboxMode = "read-only"
	SandboxWorkspaceWrite   SandboxMode = "workspace-write"
	SandboxDangerFullAccess SandboxMode = "danger-full-access"
)

// Personality defines the Codex response style.
type Personality string

const (
	PersonalityNone      Personality = "none"
	PersonalityFriendly  Personality = "friendly"
	PersonalityPragmatic Personality = "pragmatic"
)

// ReasoningEffort defines the model's reasoning budget.
type ReasoningEffort string

const (
	ReasoningNone    ReasoningEffort = "none"
	ReasoningMinimal ReasoningEffort = "minimal"
	ReasoningLow     ReasoningEffort = "low"
	ReasoningMedium  ReasoningEffort = "medium"
	ReasoningHigh    ReasoningEffort = "high"
	ReasoningXHigh   ReasoningEffort = "xhigh"
)

// ReasoningSummary defines how much reasoning summary to request.
type ReasoningSummary string

const (
	SummaryAuto     ReasoningSummary = "auto"
	SummaryConcise  ReasoningSummary = "concise"
	SummaryDetailed ReasoningSummary = "detailed"
	SummaryNone     ReasoningSummary = "none"
)

// ReviewDelivery defines where a review runs.
type ReviewDelivery string

const (
	ReviewDeliveryInline   ReviewDelivery = "inline"
	ReviewDeliveryDetached ReviewDelivery = "detached"
)

// ReviewTargetType identifies what Codex should review.
type ReviewTargetType string

const (
	ReviewTargetTypeUncommittedChanges ReviewTargetType = "uncommittedChanges"
	ReviewTargetTypeBaseBranch         ReviewTargetType = "baseBranch"
	ReviewTargetTypeCommit             ReviewTargetType = "commit"
	ReviewTargetTypeCustom             ReviewTargetType = "custom"
)

// TurnStatus describes the lifecycle state of a turn.
type TurnStatus string

const (
	TurnStatusCompleted   TurnStatus = "completed"
	TurnStatusInterrupted TurnStatus = "interrupted"
	TurnStatusFailed      TurnStatus = "failed"
	TurnStatusInProgress  TurnStatus = "inProgress"
)

// Ptr returns a pointer to v.
func Ptr[T any](v T) *T {
	return &v
}

// TextInput builds the most common user input payload for turn/start.
func TextInput(text string) UserInput {
	return UserInput{
		Type:         InputTypeText,
		Text:         text,
		TextElements: []any{},
	}
}

// ClientInfo describes the SDK client during initialize.
type ClientInfo struct {
	Name    string  `json:"name"`
	Title   *string `json:"title,omitempty"`
	Version string  `json:"version"`
}

// InitializeCapabilities declares optional client capabilities.
type InitializeCapabilities struct {
	ExperimentalAPI           bool     `json:"experimentalApi"`
	OptOutNotificationMethods []string `json:"optOutNotificationMethods,omitempty"`
}

// InitializeParams is sent with initialize.
type InitializeParams struct {
	ClientInfo   ClientInfo              `json:"clientInfo"`
	Capabilities *InitializeCapabilities `json:"capabilities,omitempty"`
}

// InitializeResponse is returned by initialize.
type InitializeResponse struct {
	UserAgent string `json:"userAgent"`
}

// ThreadStartParams starts a new thread.
type ThreadStartParams struct {
	Model                  *string         `json:"model,omitempty"`
	ModelProvider          *string         `json:"modelProvider,omitempty"`
	CWD                    *string         `json:"cwd,omitempty"`
	ApprovalPolicy         *AskForApproval `json:"approvalPolicy,omitempty"`
	Sandbox                *SandboxMode    `json:"sandbox,omitempty"`
	Config                 map[string]any  `json:"config,omitempty"`
	BaseInstructions       *string         `json:"baseInstructions,omitempty"`
	DeveloperInstructions  *string         `json:"developerInstructions,omitempty"`
	Personality            *Personality    `json:"personality,omitempty"`
	Ephemeral              *bool           `json:"ephemeral,omitempty"`
	ExperimentalRawEvents  bool            `json:"experimentalRawEvents"`
	PersistExtendedHistory bool            `json:"persistExtendedHistory"`
}

// SandboxPolicy describes the resolved sandbox policy for a thread or turn.
type SandboxPolicy struct {
	Type                string   `json:"type"`
	WritableRoots       []string `json:"writableRoots,omitempty"`
	ReadOnlyAccess      any      `json:"readOnlyAccess,omitempty"`
	NetworkAccess       any      `json:"networkAccess,omitempty"`
	Access              any      `json:"access,omitempty"`
	ExcludeTmpdirEnvVar bool     `json:"excludeTmpdirEnvVar,omitempty"`
	ExcludeSlashTmp     bool     `json:"excludeSlashTmp,omitempty"`
}

// ThreadStartResponse is returned by thread/start.
type ThreadStartResponse struct {
	Thread          Thread           `json:"thread"`
	Model           string           `json:"model"`
	ModelProvider   string           `json:"modelProvider"`
	CWD             string           `json:"cwd"`
	ApprovalPolicy  AskForApproval   `json:"approvalPolicy"`
	Sandbox         SandboxPolicy    `json:"sandbox"`
	ReasoningEffort *ReasoningEffort `json:"reasoningEffort"`
}

// TurnStartParams starts a new turn in a thread.
type TurnStartParams struct {
	ThreadID          string            `json:"threadId"`
	Input             []UserInput       `json:"input"`
	CWD               *string           `json:"cwd,omitempty"`
	ApprovalPolicy    *AskForApproval   `json:"approvalPolicy,omitempty"`
	SandboxPolicy     *SandboxPolicy    `json:"sandboxPolicy,omitempty"`
	Model             *string           `json:"model,omitempty"`
	Effort            *ReasoningEffort  `json:"effort,omitempty"`
	Summary           *ReasoningSummary `json:"summary,omitempty"`
	Personality       *Personality      `json:"personality,omitempty"`
	OutputSchema      any               `json:"outputSchema,omitempty"`
	CollaborationMode any               `json:"collaborationMode,omitempty"`
}

// TurnStartResponse is returned by turn/start.
type TurnStartResponse struct {
	Turn Turn `json:"turn"`
}

// ReviewTarget describes what Codex should review.
type ReviewTarget struct {
	Type         ReviewTargetType `json:"type"`
	Branch       string           `json:"branch,omitempty"`
	SHA          string           `json:"sha,omitempty"`
	Title        *string          `json:"title,omitempty"`
	Instructions string           `json:"instructions,omitempty"`
}

// NewUncommittedChangesReviewTarget reviews the working tree.
func NewUncommittedChangesReviewTarget() ReviewTarget {
	return ReviewTarget{Type: ReviewTargetTypeUncommittedChanges}
}

// NewBaseBranchReviewTarget reviews changes against a base branch.
func NewBaseBranchReviewTarget(branch string) ReviewTarget {
	return ReviewTarget{
		Type:   ReviewTargetTypeBaseBranch,
		Branch: branch,
	}
}

// NewCommitReviewTarget reviews a specific commit.
func NewCommitReviewTarget(sha string, title *string) ReviewTarget {
	return ReviewTarget{
		Type:  ReviewTargetTypeCommit,
		SHA:   sha,
		Title: title,
	}
}

// NewCustomReviewTarget reviews according to free-form instructions.
func NewCustomReviewTarget(instructions string) ReviewTarget {
	return ReviewTarget{
		Type:         ReviewTargetTypeCustom,
		Instructions: instructions,
	}
}

// ReviewStartParams starts a review turn in a thread.
type ReviewStartParams struct {
	ThreadID string          `json:"threadId"`
	Target   ReviewTarget    `json:"target"`
	Delivery *ReviewDelivery `json:"delivery,omitempty"`
}

// ReviewStartResponse is returned by review/start.
type ReviewStartResponse struct {
	Turn           Turn   `json:"turn"`
	ReviewThreadID string `json:"reviewThreadId"`
}

// UserInput describes a single turn input item.
type UserInput struct {
	Type         string `json:"type"`
	Text         string `json:"text,omitempty"`
	TextElements []any  `json:"text_elements,omitempty"`
	URL          string `json:"url,omitempty"`
	Path         string `json:"path,omitempty"`
	Name         string `json:"name,omitempty"`
}

// Thread is the durable app-server conversation object.
type Thread struct {
	ID            string         `json:"id"`
	Preview       string         `json:"preview"`
	ModelProvider string         `json:"modelProvider"`
	CreatedAt     int64          `json:"createdAt"`
	UpdatedAt     int64          `json:"updatedAt"`
	Path          *string        `json:"path,omitempty"`
	CWD           string         `json:"cwd"`
	CLIVersion    string         `json:"cliVersion"`
	Source        string         `json:"source"`
	GitInfo       map[string]any `json:"gitInfo,omitempty"`
	Turns         []Turn         `json:"turns"`
}

// Turn is a single execution turn within a thread.
type Turn struct {
	ID     string       `json:"id"`
	Items  []ThreadItem `json:"items"`
	Status TurnStatus   `json:"status"`
	Error  *TurnError   `json:"error,omitempty"`
}

// TurnError describes a failed turn.
type TurnError struct {
	Message           string         `json:"message"`
	CodexErrorInfo    map[string]any `json:"codexErrorInfo,omitempty"`
	AdditionalDetails *string        `json:"additionalDetails,omitempty"`
}

// ThreadItem is a minimal representation of a thread item.
type ThreadItem struct {
	Type    string      `json:"type"`
	ID      string      `json:"id"`
	Text    string      `json:"text,omitempty"`
	Review  string      `json:"review,omitempty"`
	Content []UserInput `json:"content,omitempty"`
	Summary []string    `json:"summary,omitempty"`
}

// ThreadStartedNotification is emitted after a new thread is created.
type ThreadStartedNotification struct {
	Thread Thread `json:"thread"`
}

// TurnStartedNotification is emitted after a new turn is created.
type TurnStartedNotification struct {
	ThreadID string `json:"threadId"`
	Turn     Turn   `json:"turn"`
}

// TurnCompletedNotification is emitted when a turn finishes.
type TurnCompletedNotification struct {
	ThreadID string `json:"threadId"`
	Turn     Turn   `json:"turn"`
}

// ItemStartedNotification is emitted when an item begins.
type ItemStartedNotification struct {
	Item     ThreadItem `json:"item"`
	ThreadID string     `json:"threadId"`
	TurnID   string     `json:"turnId"`
}

// ItemCompletedNotification is emitted when an item finishes.
type ItemCompletedNotification struct {
	Item     ThreadItem `json:"item"`
	ThreadID string     `json:"threadId"`
	TurnID   string     `json:"turnId"`
}

// AgentMessageDeltaNotification streams incremental agent output.
type AgentMessageDeltaNotification struct {
	ThreadID string `json:"threadId"`
	TurnID   string `json:"turnId"`
	ItemID   string `json:"itemId"`
	Delta    string `json:"delta"`
}

// ErrorNotification reports a turn-scoped error notification.
type ErrorNotification struct {
	Error     TurnError `json:"error"`
	WillRetry bool      `json:"willRetry"`
	ThreadID  string    `json:"threadId"`
	TurnID    string    `json:"turnId"`
}

// RawJSON marshals v into a json.RawMessage.
func RawJSON(v any) (json.RawMessage, error) {
	data, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	return json.RawMessage(data), nil
}
