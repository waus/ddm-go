package main

import (
	"context"
	"time"

	"github.com/charmbracelet/bubbles/textarea"
	"github.com/charmbracelet/bubbles/textinput"
	"github.com/charmbracelet/bubbles/viewport"
	"github.com/charmbracelet/lipgloss"
	"github.com/google/uuid"
	"github.com/waus/ddm-go/pkg/model"
	"github.com/waus/ddm-go/pkg/proto"
	svc "github.com/waus/ddm-go/pkg/service"
)

const (
	refreshInterval      = 2 * time.Second
	runtimePollInterval  = 250 * time.Millisecond
	messageReadDelay     = 1 * time.Second
	defaultMessageTTL    = 48 * time.Hour
	minLeftPaneWidth     = 28
	boxFrameWidth        = 4
	boxFrameHeight       = 2
	detailScrollbarWidth = 1
	localDateTimeLayout  = "2006-01-02 15:04:05"
	initialLoadStatus    = "Loading data from SQLite and starting the outbox worker."
	refreshingStatus     = "Refreshing from SQLite."
	detailScrollbarTrack = "│"
	detailScrollbarThumb = "█"
)

type focusPane int
type modalKind int
type treeNodeKind int
type newAccountField int
type composeField int

const (
	focusTree focusPane = iota
	focusMessages
)

const (
	modalNone modalKind = iota
	modalNewAccount
	modalCompose
	modalContacts
)

const (
	treeNodeCreateAccount treeNodeKind = iota
	treeNodeAccount
	treeNodeMailbox
)

const (
	newAccountFieldName newAccountField = iota
	newAccountFieldSilent
)

const (
	composeFieldSender composeField = iota
	composeFieldRecipient
	composeFieldType
	composeFieldTTL
	composeFieldBody
)

type treeNode struct {
	kind    treeNodeKind
	account model.Account
	mailbox svc.Mailbox
}

type refreshMsg struct {
	selectionKey      string
	selectedMessageID string
	accounts          []model.Account
	overview          *svc.AccountOverview
	messages          []model.Message
	contacts          []model.Contact
	runtime           svc.Status
	metricsAt         time.Time
	metricsValues     map[string]float64
	metricsErr        error
	err               error
}

type newAccountSubmittedMsg struct {
	accountName string
	err         error
}

type composeSubmittedMsg struct {
	messageID string
	err       error
}

type contactsLoadedMsg struct {
	accountAddress string
	contacts       []model.Contact
	err            error
}

type contactSubmittedMsg struct {
	contact *model.Contact
	err     error
}

type tickMsg time.Time
type runtimeTickMsg time.Time
type messageReadDueMsg struct {
	selectionKey string
	messageID    uuid.UUID
}

type messageMarkedReadMsg struct {
	messageID uuid.UUID
	err       error
}

type daemonErrMsg struct {
	err error
}

type newAccountForm struct {
	input  textinput.Model
	focus  newAccountField
	silent bool
}

type composeForm struct {
	accounts    []model.Account
	senderIndex int
	messageType proto.MessageType
	focus       composeField
	recipient   textinput.Model
	ttl         textinput.Model
	body        textarea.Model
}

type contactsForm struct {
	accounts     []model.Account
	accountIndex int
	name         textinput.Model
	address      textinput.Model
	focus        int
	contacts     []model.Contact
}

type appModel struct {
	workdir string
	ctx     context.Context
	service *svc.App

	width  int
	height int

	focus focusPane
	modal modalKind

	accounts  []model.Account
	tree      []treeNode
	treeIndex int

	overview        *svc.AccountOverview
	messages        []model.Message
	messageContacts []model.Contact
	messageIndex    int

	pendingReadSelectionKey string
	pendingReadMessageID    uuid.UUID

	detail        viewport.Model
	detailContent string

	newAccount newAccountForm
	compose    composeForm
	contacts   contactsForm

	status       string
	errMsg       string
	runtime      svc.Status
	spinnerFrame int

	metricsScreen bool
	metricsLastAt time.Time
	metricsErrMsg string
	metrics       map[string]float64
}

var (
	appTitleStyle   = lipgloss.NewStyle().Bold(true).Foreground(lipgloss.Color("86"))
	focusedBoxStyle = lipgloss.NewStyle().
			Border(lipgloss.RoundedBorder()).
			BorderForeground(lipgloss.Color("86")).
			Padding(0, 1)
	blurredBoxStyle = lipgloss.NewStyle().
			Border(lipgloss.RoundedBorder()).
			BorderForeground(lipgloss.Color("240")).
			Padding(0, 1)
	selectedLineStyle         = lipgloss.NewStyle().Foreground(lipgloss.Color("229")).Background(lipgloss.Color("62"))
	messageHeaderStyle        = lipgloss.NewStyle().Bold(true).Foreground(lipgloss.Color("252"))
	unreadMessageStyle        = lipgloss.NewStyle().Bold(true).Foreground(lipgloss.Color("255"))
	readMessageStyle          = lipgloss.NewStyle().Foreground(lipgloss.Color("248"))
	mutedStyle                = lipgloss.NewStyle().Foreground(lipgloss.Color("244"))
	errorStyle                = lipgloss.NewStyle().Foreground(lipgloss.Color("203"))
	statusStyle               = lipgloss.NewStyle().Foreground(lipgloss.Color("250"))
	detailScrollbarTrackStyle = lipgloss.NewStyle().Foreground(lipgloss.Color("238"))
	detailScrollbarThumbStyle = lipgloss.NewStyle().Foreground(lipgloss.Color("245"))
)

var tuiMetricSpecs = []metricSpec{
	{
		key:   "sync_sources",
		title: "Registered sync sources",
		name:  "ddm_sync_sources",
	},
	{
		key:        "sync_blobs_imported",
		title:      "Imported sync blobs (total)",
		name:       "ddm_sync_source_blobs_total",
		labelName:  "result",
		labelValue: "imported",
	},
	{
		key:        "sync_dispatch_ok",
		title:      "Sync dispatch success (total)",
		name:       "ddm_sync_source_dispatch_total",
		labelName:  "result",
		labelValue: "ok",
	},
	{
		key:   "p2p_connected_peers",
		title: "Connected P2P peers",
		name:  "ddm_p2p_connected_peers",
	},
	{
		key:   "p2p_dht_routing_peers",
		title: "P2P DHT routing peers",
		name:  "ddm_p2p_dht_routing_table_peers",
	},
}

var sendingSpinnerFrames = []string{"|", "/", "-", "\\"}
