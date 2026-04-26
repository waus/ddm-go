package main

import (
	"context"
	"fmt"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/waus/ddm-go/pkg/model"
	"github.com/waus/ddm-go/pkg/pow"
	"github.com/waus/ddm-go/pkg/proto"
	svc "github.com/waus/ddm-go/pkg/service"

	"github.com/charmbracelet/bubbles/textinput"
	"github.com/charmbracelet/bubbles/viewport"
	"github.com/charmbracelet/lipgloss"
	"github.com/google/uuid"
)

func TestRenderStatusPaneOmitsMessageID(t *testing.T) {
	model := appModel{
		status: "Working.",
		runtime: svc.Status{
			PoW: pow.Status{
				Activity: pow.RuntimeActivitySending,
				Progress: 0.42,
			},
		},
		metrics: make(map[string]float64),
	}

	rendered := model.renderStatusPane(48, 10)
	if !strings.Contains(rendered, "PoW") {
		t.Fatalf("status pane = %q, want PoW section", rendered)
	}
	if !strings.Contains(rendered, "sending") {
		t.Fatalf("status pane = %q, want sending label", rendered)
	}
	if uuidPattern.MatchString(rendered) {
		t.Fatalf("status pane leaked message id: %q", rendered)
	}
	if shortIDPattern.MatchString(rendered) {
		t.Fatalf("status pane leaked message id fragment: %q", rendered)
	}
}

func TestRenderStatusPaneShowsDetailScrollHintOnlyForFocusedMessages(t *testing.T) {
	model := appModel{
		focus:   focusMessages,
		tree:    []treeNode{{kind: treeNodeMailbox}},
		metrics: make(map[string]float64),
	}

	rendered := model.renderStatusPane(80, 10)
	if !strings.Contains(rendered, "PgUp/PgDn scroll details.") {
		t.Fatalf("status pane = %q, want detail scroll hint", rendered)
	}

	model.focus = focusTree
	rendered = model.renderStatusPane(80, 10)
	if strings.Contains(rendered, "PgUp/PgDn scroll details.") {
		t.Fatalf("status pane = %q, want no detail scroll hint outside focused messages", rendered)
	}
}

func TestTreePaneLinesScrollsAroundSelection(t *testing.T) {
	accounts := make([]model.Account, 8)
	for idx := range accounts {
		accounts[idx] = model.Account{
			Name:    fmt.Sprintf("account-%d", idx),
			Address: fmt.Sprintf("address-%d", idx),
		}
	}
	tree := buildTree(accounts)
	model := appModel{
		tree:      tree,
		treeIndex: len(tree) - 3,
	}

	lines := model.treePaneLines(7, 26)
	rendered := strings.Join(lines, "\n")
	if height := lipgloss.Height(rendered); height > 7 {
		t.Fatalf("tree pane rendered height %d, want at most 7: %q", height, rendered)
	}
	if !strings.Contains(rendered, "account-7") {
		t.Fatalf("tree pane = %q, want selected account visible", rendered)
	}
	if strings.Contains(rendered, "+ New account") {
		t.Fatalf("tree pane = %q, want top entries scrolled out", rendered)
	}

	treePane := model.renderTreePane(32, 9)
	if height := lipgloss.Height(treePane); height > 9 {
		t.Fatalf("tree pane box rendered height %d, want at most 9: %q", height, treePane)
	}

	tinyLines := model.treePaneLines(2, 26)
	tinyRendered := strings.Join(tinyLines, "\n")
	if !strings.Contains(tinyRendered, "account-7") {
		t.Fatalf("tiny tree pane = %q, want selected row visible", tinyRendered)
	}
}

func TestDetailTextFormatsMessageMetadata(t *testing.T) {
	previousLocal := time.Local
	time.Local = time.FixedZone("test-local", 3*60*60)
	defer func() { time.Local = previousLocal }()

	model := appModel{
		tree: []treeNode{{kind: treeNodeMailbox}},
		messages: []model.Message{
			{
				ID:               uuid.MustParse("390a9cdd-3b4c-ecab-1b98-e51bc990ccb0"),
				State:            model.MessageStateReceived,
				PayloadType:      proto.MessageTypePlain,
				SenderAddress:    "sender",
				RecipientAddress: "recipient",
				StreamID:         proto.StreamID(0x8dba6d1),
				CreatedAt:        time.Date(2026, 4, 19, 9, 52, 31, 0, time.UTC),
				ExpiresAt:        time.Date(2026, 4, 20, 9, 52, 31, 0, time.UTC),
				TTLSeconds:       int64((20*time.Hour + 54*time.Minute + 59*time.Second) / time.Second),
				IsRead:           true,
				Payload:          []byte("speed test"),
			},
		},
	}

	rendered := model.detailText()
	for _, unwanted := range []string{"Read:", "Expires:", "\nTTL:", "\nStream:"} {
		if strings.Contains(rendered, unwanted) {
			t.Fatalf("detail text = %q, must not contain %q", rendered, unwanted)
		}
	}
	if !strings.Contains(rendered, "To:       recipient (stream: 08dba6d1)") {
		t.Fatalf("detail text = %q, want stream next to recipient", rendered)
	}
	if !strings.Contains(rendered, "Created:  2026-04-19 12:52:31 (TTL: 20h54m59s)") {
		t.Fatalf("detail text = %q, want local created timestamp with TTL", rendered)
	}
}

func TestRenderDetailViewportShowsScrollbarOnlyForOverflowingText(t *testing.T) {
	detail := viewport.New(12, 4)
	detail.SetContent(strings.Join([]string{
		"line 1",
		"line 2",
		"line 3",
		"line 4",
		"line 5",
		"line 6",
	}, "\n"))
	model := appModel{detail: detail}

	rendered := model.renderDetailViewport()
	if !strings.Contains(rendered, detailScrollbarThumb) {
		t.Fatalf("detail viewport = %q, want scrollbar thumb", rendered)
	}
	if !strings.Contains(rendered, detailScrollbarTrack) {
		t.Fatalf("detail viewport = %q, want scrollbar track", rendered)
	}

	detail.SetContent("short")
	model.detail = detail
	rendered = model.renderDetailViewport()
	if strings.Contains(rendered, detailScrollbarThumb) || strings.Contains(rendered, detailScrollbarTrack) {
		t.Fatalf("detail viewport = %q, want no scrollbar for short content", rendered)
	}
}

func TestScrollbarThumbTracksScrollPosition(t *testing.T) {
	top, height := scrollbarThumb(10, 4, 20, 0)
	if top != 0 || height != 2 {
		t.Fatalf("top scrollbar thumb = (%d, %d), want (0, 2)", top, height)
	}

	top, height = scrollbarThumb(10, 4, 20, 1)
	if top != 8 || height != 2 {
		t.Fatalf("bottom scrollbar thumb = (%d, %d), want (8, 2)", top, height)
	}
}

func TestRenderNewAccountModalIncludesUncheckedSilentOption(t *testing.T) {
	input := textinput.New()
	input.Prompt = "> "
	input.Focus()
	model := appModel{
		newAccount: newAccountForm{
			input: input,
			focus: newAccountFieldName,
		},
	}

	rendered := model.renderNewAccountModal()
	if !strings.Contains(rendered, "[ ] Silent account - no delivery receipts") {
		t.Fatalf("new account modal = %q, want unchecked silent account option", rendered)
	}
	if strings.Contains(rendered, "[x] Silent account") {
		t.Fatalf("new account modal = %q, silent account must be unchecked by default", rendered)
	}
}

func TestCreateAccountCmdUsesSilentPolicy(t *testing.T) {
	service, err := svc.NewApp(t.TempDir())
	if err != nil {
		t.Fatalf("new app: %v", err)
	}
	defer func() { _ = service.Close() }()

	for _, tc := range []struct {
		name    string
		silent  bool
		wantACK bool
	}{
		{name: "acked", wantACK: true},
		{name: "silent", silent: true},
	} {
		msg := createAccountCmd(context.Background(), service, tc.name, tc.silent)()
		submitted, ok := msg.(newAccountSubmittedMsg)
		if !ok {
			t.Fatalf("create account msg type = %T, want newAccountSubmittedMsg", msg)
		}
		if submitted.err != nil {
			t.Fatalf("create account %q: %v", tc.name, submitted.err)
		}
		accountAddress, ok := accountAddressByName(t, service, tc.name)
		if !ok {
			t.Fatalf("account %q was not stored", tc.name)
		}
		address, err := proto.ParseAddress(accountAddress)
		if err != nil {
			t.Fatalf("parse address %q: %v", tc.name, err)
		}
		if address.RequiresACK() != tc.wantACK {
			t.Fatalf("account %q RequiresACK = %v, want %v", tc.name, address.RequiresACK(), tc.wantACK)
		}
	}
}

func accountAddressByName(t *testing.T, service *svc.App, name string) (string, bool) {
	t.Helper()

	accounts, err := service.ListAccounts(context.Background())
	if err != nil {
		t.Fatalf("list accounts: %v", err)
	}
	for _, account := range accounts {
		if account.Name == name {
			return account.Address, true
		}
	}
	return "", false
}

var uuidPattern = regexp.MustCompile(`[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}`)
var shortIDPattern = regexp.MustCompile(`[0-9a-f]{12}`)
