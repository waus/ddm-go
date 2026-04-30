package main

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/waus/ddm-go/pkg/model"
	"github.com/waus/ddm-go/pkg/proto"
	svc "github.com/waus/ddm-go/pkg/service"

	"github.com/charmbracelet/bubbles/textinput"
	"github.com/charmbracelet/bubbles/viewport"
	tea "github.com/charmbracelet/bubbletea"
	"github.com/google/uuid"
)

func newAppModel(workdir string, ctx context.Context, service *svc.App) appModel {
	accountInput := textinput.New()
	accountInput.Placeholder = "Account name (blank = auto)"
	accountInput.CharLimit = 128
	accountInput.Prompt = "> "
	accountInput.Focus()

	compose := newComposeForm(nil, "")
	contacts := newContactsForm(nil, "")
	return appModel{
		workdir:    workdir,
		ctx:        ctx,
		service:    service,
		focus:      focusTree,
		tree:       []treeNode{{kind: treeNodeCreateAccount}},
		newAccount: newAccountForm{input: accountInput},
		compose:    compose,
		contacts:   contacts,
		status:     initialLoadStatus,
		detail:     viewport.New(0, 0),
		errMsg:     "",
		metrics:    make(map[string]float64, len(tuiMetricSpecs)),
	}
}

func loadContactsCmd(ctx context.Context, service *svc.App, form contactsForm) tea.Cmd {
	return func() tea.Msg {
		if ctx == nil {
			ctx = context.Background()
		}
		account, ok := form.account()
		if !ok {
			return contactsLoadedMsg{}
		}
		contacts, err := service.ListContacts(ctx, account)
		return contactsLoadedMsg{
			accountAddress: account.Address,
			contacts:       contacts,
			err:            err,
		}
	}
}

func submitContactCmd(ctx context.Context, service *svc.App, form contactsForm) tea.Cmd {
	return func() tea.Msg {
		if ctx == nil {
			ctx = context.Background()
		}
		account, ok := form.account()
		if !ok {
			return contactSubmittedMsg{err: fmt.Errorf("at least one local account is required")}
		}
		address, err := proto.ParseAddress(strings.TrimSpace(form.address.Value()))
		if err != nil {
			return contactSubmittedMsg{err: fmt.Errorf("parse contact address: %w", err)}
		}
		contact, err := service.AddContact(ctx, account, strings.TrimSpace(form.name.Value()), address)
		if err != nil {
			return contactSubmittedMsg{err: err}
		}
		return contactSubmittedMsg{contact: contact}
	}
}

func (m appModel) Init() tea.Cmd {
	return tea.Batch(
		m.refreshCmd(),
		refreshTickCmd(),
		runtimeTickCmd(),
	)
}

func refreshTickCmd() tea.Cmd {
	return tea.Tick(refreshInterval, func(t time.Time) tea.Msg {
		return tickMsg(t)
	})
}

func runtimeTickCmd() tea.Cmd {
	return tea.Tick(runtimePollInterval, func(t time.Time) tea.Msg {
		return runtimeTickMsg(t)
	})
}

func messageReadDueCmd(selectionKey string, messageID uuid.UUID) tea.Cmd {
	return tea.Tick(messageReadDelay, func(time.Time) tea.Msg {
		return messageReadDueMsg{
			selectionKey: selectionKey,
			messageID:    messageID,
		}
	})
}

func (m appModel) refreshCmd() tea.Cmd {
	return loadSnapshotCmd(m.ctx, m.service, m.currentSelectionKey(), m.currentMessageID())
}

func markMessageReadCmd(ctx context.Context, service *svc.App, account model.Account, messageID uuid.UUID) tea.Cmd {
	return func() tea.Msg {
		if ctx == nil {
			ctx = context.Background()
		}
		return messageMarkedReadMsg{
			messageID: messageID,
			err:       service.MarkMessageRead(ctx, account, messageID),
		}
	}
}

func loadSnapshotCmd(ctx context.Context, service *svc.App, selectionKey string, selectedMessageID string) tea.Cmd {
	return func() tea.Msg {
		metricsValues, metricsErr := collectTUIMetrics()
		if ctx == nil {
			ctx = context.Background()
		}
		accounts, err := service.ListAccounts(ctx)
		if err != nil {
			return refreshMsg{err: err, metricsErr: metricsErr}
		}
		resolvedKey, selectedAccount, mailbox := resolveSelection(accounts, selectionKey)
		msg := refreshMsg{
			selectionKey:      resolvedKey,
			selectedMessageID: selectedMessageID,
			accounts:          accounts,
			runtime:           service.Status(),
			metricsAt:         time.Now().UTC(),
			metricsValues:     metricsValues,
			metricsErr:        metricsErr,
		}
		if selectedAccount == nil {
			return msg
		}
		contacts, err := service.ListContacts(ctx, *selectedAccount)
		if err != nil {
			msg.err = err
			return msg
		}
		msg.contacts = contacts
		if mailbox == "" {
			overview, err := service.GetAccountOverview(ctx, *selectedAccount)
			msg.overview = &overview
			msg.err = err
			return msg
		}
		messages, err := service.ListMailboxMessages(ctx, *selectedAccount, mailbox)
		msg.messages = messages
		msg.err = err
		return msg
	}
}

func createAccountCmd(ctx context.Context, service *svc.App, accountName string, silent bool) tea.Cmd {
	return func() tea.Msg {
		if ctx == nil {
			ctx = context.Background()
		}
		policy := proto.AddressPolicyAckExpected
		if silent {
			policy = 0
		}
		account, err := service.CreateAccountWithPolicy(ctx, accountName, policy)
		if err != nil {
			return newAccountSubmittedMsg{err: err}
		}
		return newAccountSubmittedMsg{accountName: account.Name}
	}
}

func submitComposeCmd(ctx context.Context, service *svc.App, form composeForm) tea.Cmd {
	return func() tea.Msg {
		if ctx == nil {
			ctx = context.Background()
		}
		sender, ok := form.sender()
		if !ok {
			return composeSubmittedMsg{err: fmt.Errorf("at least one local account is required")}
		}
		ttl := defaultMessageTTL
		if rawTTL := strings.TrimSpace(form.ttl.Value()); rawTTL != "" {
			parsedTTL, err := time.ParseDuration(rawTTL)
			if err != nil {
				return composeSubmittedMsg{err: fmt.Errorf("parse ttl: %w", err)}
			}
			ttl = parsedTTL
		}
		recipient, err := proto.ParseAddress(strings.TrimSpace(form.recipient.Value()))
		if err != nil {
			return composeSubmittedMsg{err: fmt.Errorf("parse recipient: %w", err)}
		}
		body := form.body.Value()
		var message *model.Message
		switch form.messageType {
		case proto.MessageTypePlain:
			message, err = service.SendTextMessage(ctx, sender, recipient, body, ttl)
		case proto.MessageTypeMarkdown:
			message, err = service.SendMarkdownMessage(ctx, sender, recipient, body, ttl)
		default:
			err = fmt.Errorf("unsupported message type %d", form.messageType)
		}
		if err != nil {
			return composeSubmittedMsg{err: err}
		}
		return composeSubmittedMsg{messageID: message.ID.String()}
	}
}

func (m appModel) Update(msg tea.Msg) (tea.Model, tea.Cmd) {
	switch msg := msg.(type) {
	case tea.WindowSizeMsg:
		m.width = msg.Width
		m.height = msg.Height
		m.resizeDetailViewport()
		return m, m.syncReadTracking()
	case refreshMsg:
		if msg.err != nil {
			m.errMsg = msg.err.Error()
			m.status = "Refresh failed."
			return m, nil
		}
		m.applySnapshot(msg)
		if m.status == initialLoadStatus || m.status == refreshingStatus {
			m.status = ""
		}
		return m, m.syncReadTracking()
	case tickMsg:
		if m.modal != modalNone {
			return m, refreshTickCmd()
		}
		return m, tea.Batch(refreshTickCmd(), m.refreshCmd())
	case runtimeTickMsg:
		m.spinnerFrame++
		if m.spinnerFrame >= len(sendingSpinnerFrames) {
			m.spinnerFrame = 0
		}
		m.runtime = m.service.Status()
		return m, runtimeTickCmd()
	case messageReadDueMsg:
		account, message, ok := m.currentUnreadInboxMessage()
		if !ok {
			return m, nil
		}
		if m.pendingReadSelectionKey != msg.selectionKey || m.pendingReadMessageID != msg.messageID {
			return m, nil
		}
		if m.currentSelectionKey() != msg.selectionKey || message.ID != msg.messageID {
			return m, nil
		}
		return m, markMessageReadCmd(m.ctx, m.service, account, msg.messageID)
	case messageMarkedReadMsg:
		if msg.err != nil {
			m.errMsg = msg.err.Error()
			m.status = "Marking message as read failed."
			return m, nil
		}
		if m.pendingReadMessageID == msg.messageID {
			m.clearReadTracking()
		}
		return m, m.refreshCmd()
	case daemonErrMsg:
		m.errMsg = msg.err.Error()
		m.status = "Background daemon failed."
		return m, tea.Quit
	case newAccountSubmittedMsg:
		if msg.err != nil {
			m.errMsg = msg.err.Error()
			m.status = "Account creation failed."
			return m, nil
		}
		m.modal = modalNone
		m.newAccount = newAccountForm{input: m.newAccount.input}
		m.newAccount.input.SetValue("")
		m.newAccount.input.Focus()
		m.errMsg = ""
		m.status = fmt.Sprintf("Account %q created.", msg.accountName)
		return m, m.refreshCmd()
	case composeSubmittedMsg:
		if msg.err != nil {
			m.errMsg = msg.err.Error()
			m.status = "Message enqueue failed."
			return m, nil
		}
		m.modal = modalNone
		m.compose = newComposeForm(m.accounts, m.selectedAccountAddress())
		m.errMsg = ""
		m.status = fmt.Sprintf("Queued message %s.", formatMessageIDAsUUID(msg.messageID))
		return m, m.refreshCmd()
	case contactsLoadedMsg:
		if msg.err != nil {
			m.errMsg = msg.err.Error()
			m.status = "Loading contacts failed."
			return m, nil
		}
		m.contacts.setContacts(msg.contacts)
		return m, nil
	case contactSubmittedMsg:
		if msg.err != nil {
			m.errMsg = msg.err.Error()
			m.status = "Contact save failed."
			return m, nil
		}
		m.contacts.name.SetValue("")
		m.contacts.address.SetValue("")
		m.errMsg = ""
		m.status = "Contact saved."
		return m, loadContactsCmd(m.ctx, m.service, m.contacts)
	case tea.KeyMsg:
		if m.modal != modalNone {
			return m.updateModal(msg)
		}
		return m.updateMain(msg)
	}
	return m, nil
}

func (m appModel) updateMain(msg tea.KeyMsg) (tea.Model, tea.Cmd) {
	switch msg.String() {
	case "ctrl+c", "q":
		return m, tea.Quit
	case "ctrl+g":
		m.metricsScreen = !m.metricsScreen
		m.errMsg = ""
		if m.metricsScreen {
			m.status = "Metrics screen enabled."
		} else {
			m.status = "Metrics screen disabled."
		}
		return m, m.syncReadTracking()
	case "tab":
		if m.metricsScreen {
			return m, nil
		}
		if m.selectedTreeNode().kind == treeNodeMailbox && len(m.messages) > 0 {
			if m.focus == focusTree {
				m.focus = focusMessages
			} else {
				m.focus = focusTree
			}
		}
		return m, nil
	case "r":
		m.errMsg = ""
		m.status = refreshingStatus
		return m, m.refreshCmd()
	case "a", "c":
		m.openNewAccountModal()
		return m, nil
	case "n":
		if len(m.accounts) == 0 {
			m.errMsg = "Create an account before composing a message."
			m.status = "No local accounts available."
			return m, nil
		}
		m.openComposeModal()
		return m, nil
	case "b":
		if len(m.accounts) == 0 {
			m.errMsg = "Create an account before opening contacts."
			m.status = "No local accounts available."
			return m, nil
		}
		m.openContactsModal()
		return m, loadContactsCmd(m.ctx, m.service, m.contacts)
	}
	if m.metricsScreen {
		return m, nil
	}

	if m.focus == focusTree {
		switch msg.String() {
		case "up", "k":
			if m.treeIndex > 0 {
				m.treeIndex--
				m.clearReadTracking()
				m.errMsg = ""
				m.status = "Selection changed."
				return m, m.refreshCmd()
			}
			return m, nil
		case "down", "j":
			if m.treeIndex < len(m.tree)-1 {
				m.treeIndex++
				m.clearReadTracking()
				m.errMsg = ""
				m.status = "Selection changed."
				return m, m.refreshCmd()
			}
			return m, nil
		case "enter":
			if m.selectedTreeNode().kind == treeNodeCreateAccount {
				m.openNewAccountModal()
			}
			return m, nil
		}
	}

	if m.focus == focusMessages && m.selectedTreeNode().kind == treeNodeMailbox {
		switch msg.String() {
		case "up", "k":
			if m.messageIndex > 0 {
				m.messageIndex--
				m.syncDetailViewport()
				return m, m.syncReadTracking()
			}
			return m, nil
		case "down", "j":
			if m.messageIndex < len(m.messages)-1 {
				m.messageIndex++
				m.syncDetailViewport()
				return m, m.syncReadTracking()
			}
			return m, nil
		case "pgup", "pgdown", "ctrl+u", "ctrl+d":
			var cmd tea.Cmd
			m.detail, cmd = m.detail.Update(msg)
			return m, cmd
		}
	}
	return m, nil
}

func (m appModel) updateModal(msg tea.KeyMsg) (tea.Model, tea.Cmd) {
	switch m.modal {
	case modalNewAccount:
		switch msg.String() {
		case "esc":
			m.modal = modalNone
			m.errMsg = ""
			return m, m.syncReadTracking()
		case "enter":
			m.status = "Creating account."
			m.errMsg = ""
			return m, createAccountCmd(m.ctx, m.service, strings.TrimSpace(m.newAccount.input.Value()), m.newAccount.silent)
		case "tab", "shift+tab":
			m.newAccount.toggleFocus()
			return m, nil
		case "left", "right", "h", "l", " ":
			if m.newAccount.focus == newAccountFieldSilent {
				m.newAccount.silent = !m.newAccount.silent
				return m, nil
			}
		}
		if m.newAccount.focus != newAccountFieldName {
			return m, nil
		}
		var cmd tea.Cmd
		m.newAccount.input, cmd = m.newAccount.input.Update(msg)
		return m, cmd
	case modalCompose:
		switch msg.String() {
		case "esc":
			m.modal = modalNone
			m.errMsg = ""
			return m, m.syncReadTracking()
		case "ctrl+s":
			m.status = "Queueing message."
			m.errMsg = ""
			return m, submitComposeCmd(m.ctx, m.service, m.compose)
		case "tab":
			m.compose.advanceFocus(1)
			return m, nil
		case "shift+tab":
			m.compose.advanceFocus(-1)
			return m, nil
		case "left", "h":
			switch m.compose.focus {
			case composeFieldSender:
				m.compose.moveSender(-1)
				return m, nil
			case composeFieldType:
				m.compose.toggleMessageType()
				return m, nil
			}
		case "right", "l":
			switch m.compose.focus {
			case composeFieldSender:
				m.compose.moveSender(1)
				return m, nil
			case composeFieldType:
				m.compose.toggleMessageType()
				return m, nil
			}
		}
		switch m.compose.focus {
		case composeFieldRecipient:
			var cmd tea.Cmd
			m.compose.recipient, cmd = m.compose.recipient.Update(msg)
			return m, cmd
		case composeFieldTTL:
			var cmd tea.Cmd
			m.compose.ttl, cmd = m.compose.ttl.Update(msg)
			return m, cmd
		case composeFieldBody:
			var cmd tea.Cmd
			m.compose.body, cmd = m.compose.body.Update(msg)
			return m, cmd
		default:
			return m, nil
		}
	case modalContacts:
		switch msg.String() {
		case "esc":
			m.modal = modalNone
			m.errMsg = ""
			return m, m.syncReadTracking()
		case "enter", "ctrl+s":
			m.status = "Saving contact."
			m.errMsg = ""
			return m, submitContactCmd(m.ctx, m.service, m.contacts)
		case "tab":
			m.contacts.advanceFocus(1)
			return m, nil
		case "shift+tab":
			m.contacts.advanceFocus(-1)
			return m, nil
		case "left", "h":
			if m.contacts.focus == contactsFieldAccount {
				m.contacts.moveAccount(-1)
				return m, loadContactsCmd(m.ctx, m.service, m.contacts)
			}
		case "right", "l":
			if m.contacts.focus == contactsFieldAccount {
				m.contacts.moveAccount(1)
				return m, loadContactsCmd(m.ctx, m.service, m.contacts)
			}
		}
		switch m.contacts.focus {
		case contactsFieldName:
			var cmd tea.Cmd
			m.contacts.name, cmd = m.contacts.name.Update(msg)
			return m, cmd
		case contactsFieldAddress:
			var cmd tea.Cmd
			m.contacts.address, cmd = m.contacts.address.Update(msg)
			return m, cmd
		default:
			return m, nil
		}
	}
	return m, nil
}

func (m *appModel) applySnapshot(msg refreshMsg) {
	m.accounts = append([]model.Account(nil), msg.accounts...)
	m.tree = buildTree(msg.accounts)
	m.treeIndex = indexTreeByKey(m.tree, msg.selectionKey)
	if m.treeIndex < 0 {
		m.treeIndex = 0
	}
	if msg.overview != nil {
		overviewCopy := *msg.overview
		m.overview = &overviewCopy
	} else {
		m.overview = nil
	}
	m.messages = append([]model.Message(nil), msg.messages...)
	m.messageContacts = append([]model.Contact(nil), msg.contacts...)
	m.runtime = msg.runtime
	m.applyMetrics(msg.metricsAt, msg.metricsValues, msg.metricsErr)
	m.messageIndex = indexMessageByID(m.messages, msg.selectedMessageID)
	if m.messageIndex < 0 && len(m.messages) > 0 {
		m.messageIndex = 0
	}
	if len(m.messages) == 0 {
		m.messageIndex = 0
	}
	if len(m.accounts) == 0 {
		m.focus = focusTree
	}
	if m.selectedTreeNode().kind != treeNodeMailbox || len(m.messages) == 0 {
		m.focus = focusTree
	}
	m.resizeDetailViewport()
}

func (m *appModel) applyMetrics(at time.Time, values map[string]float64, collectErr error) {
	if !at.IsZero() {
		m.metricsLastAt = at
	}
	if collectErr != nil {
		m.metricsErrMsg = collectErr.Error()
		return
	}
	m.metricsErrMsg = ""
	next := make(map[string]float64, len(values))
	for key, value := range values {
		next[key] = value
	}
	m.metrics = next
}

func (m *appModel) resizeDetailViewport() {
	rightWidth := max(20, m.width-paneLeftWidth(m.width))
	contentHeight := max(8, m.height-2)
	_, detailHeight := splitRightPaneHeights(contentHeight)
	m.detail.Width = max(0, rightWidth-boxFrameWidth-blurredBoxStyle.GetHorizontalPadding()-detailScrollbarWidth)
	m.detail.Height = max(0, detailHeight-boxFrameHeight-1)
	m.syncDetailViewport()
}

func (m *appModel) syncDetailViewport() {
	m.detailContent = m.detailText()
	m.detail.SetContent(m.detailContent)
}

func (m *appModel) currentUnreadInboxMessage() (model.Account, model.Message, bool) {
	if m.modal != modalNone || m.metricsScreen || m.width <= 0 || m.height <= 0 {
		return model.Account{}, model.Message{}, false
	}
	node := m.selectedTreeNode()
	if node.kind != treeNodeMailbox || node.mailbox != svc.MailboxInbox {
		return model.Account{}, model.Message{}, false
	}
	if len(m.messages) == 0 || m.messageIndex < 0 || m.messageIndex >= len(m.messages) {
		return model.Account{}, model.Message{}, false
	}
	message := m.messages[m.messageIndex]
	if message.IsRead {
		return model.Account{}, model.Message{}, false
	}
	return node.account, message, true
}

func (m *appModel) clearReadTracking() {
	m.pendingReadSelectionKey = ""
	m.pendingReadMessageID = uuid.Nil
}

func (m *appModel) syncReadTracking() tea.Cmd {
	_, message, ok := m.currentUnreadInboxMessage()
	if !ok {
		m.clearReadTracking()
		return nil
	}
	selectionKey := m.currentSelectionKey()
	if m.pendingReadSelectionKey == selectionKey && m.pendingReadMessageID == message.ID {
		return nil
	}
	m.pendingReadSelectionKey = selectionKey
	m.pendingReadMessageID = message.ID
	return messageReadDueCmd(selectionKey, message.ID)
}

func (m *appModel) currentSelectionKey() string {
	if len(m.accounts) == 0 {
		return ""
	}
	return m.selectedTreeNode().key()
}

func (m *appModel) currentMessageID() string {
	if m.selectedTreeNode().kind != treeNodeMailbox || len(m.messages) == 0 || m.messageIndex >= len(m.messages) {
		return ""
	}
	return m.messages[m.messageIndex].ID.String()
}

func (m *appModel) selectedTreeNode() treeNode {
	if len(m.tree) == 0 {
		return treeNode{kind: treeNodeCreateAccount}
	}
	if m.treeIndex < 0 || m.treeIndex >= len(m.tree) {
		return m.tree[0]
	}
	return m.tree[m.treeIndex]
}

func (m *appModel) selectedAccountAddress() string {
	node := m.selectedTreeNode()
	switch node.kind {
	case treeNodeAccount, treeNodeMailbox:
		return node.account.Address
	default:
		return ""
	}
}

func (m *appModel) openNewAccountModal() {
	m.modal = modalNewAccount
	m.clearReadTracking()
	m.errMsg = ""
	m.status = "Create a local account."
	m.newAccount.focus = newAccountFieldName
	m.newAccount.silent = false
	m.newAccount.input.Focus()
}

func (m *appModel) openComposeModal() {
	m.modal = modalCompose
	m.clearReadTracking()
	m.compose = newComposeForm(m.accounts, m.selectedAccountAddress())
	m.compose.setDimensions(min(72, max(36, m.width-12)))
	m.errMsg = ""
	m.status = "Fill the fields and press Ctrl+S to queue the message."
}

func (m *appModel) openContactsModal() {
	m.modal = modalContacts
	m.clearReadTracking()
	m.contacts = newContactsForm(m.accounts, m.selectedAccountAddress())
	m.errMsg = ""
	m.status = "Manage contacts. Press Ctrl+S or Enter to save."
}
