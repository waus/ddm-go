package main

import (
	"fmt"
	"strings"
	"time"

	"github.com/waus/ddm-go/pkg/model"
	"github.com/waus/ddm-go/pkg/pow"
	"github.com/waus/ddm-go/pkg/proto"
	svc "github.com/waus/ddm-go/pkg/service"

	"github.com/charmbracelet/lipgloss"
)

func (m appModel) View() string {
	if m.modal != modalNone {
		return m.renderModal()
	}
	if m.width == 0 || m.height == 0 {
		return "Loading terminal size..."
	}
	if m.metricsScreen {
		return m.renderMetricsScreen()
	}

	leftWidth := paneLeftWidth(m.width)
	rightWidth := max(20, m.width-leftWidth)
	contentHeight := max(8, m.height-2)
	treeHeight, statusHeight := splitLeftPaneHeights(contentHeight)

	header := appTitleStyle.Render("DDM TUI") + "  " + mutedStyle.Render(m.workdir)
	left := lipgloss.JoinVertical(
		lipgloss.Left,
		m.renderTreePane(leftWidth, treeHeight),
		m.renderStatusPane(leftWidth, statusHeight),
	)
	right := m.renderRightPane(rightWidth, contentHeight)

	return lipgloss.JoinVertical(
		lipgloss.Left,
		header,
		lipgloss.JoinHorizontal(lipgloss.Top, left, right),
	)
}

func (m appModel) renderTreePane(width int, height int) string {
	style := blurredBoxStyle
	if m.focus == focusTree {
		style = focusedBoxStyle
	}
	innerWidth := max(1, width-boxFrameWidth)
	innerHeight := max(1, height-boxFrameHeight)
	contentWidth := max(1, innerWidth-focusedBoxStyle.GetHorizontalPadding())
	return style.Width(innerWidth).Height(innerHeight).Render(strings.Join(m.treePaneLines(innerHeight, contentWidth), "\n"))
}

func (m appModel) treePaneLines(maxLines int, contentWidth int) []string {
	if maxLines <= 0 {
		return nil
	}
	lines := []string{"Accounts"}
	remainingLines := maxLines - len(lines)
	if remainingLines <= 0 {
		return lines
	}

	if remainingLines >= 8 {
		hint := mutedStyle.Width(contentWidth).Render("Up/Down navigate. n compose. b contacts. Ctrl+G metrics.")
		hintHeight := lipgloss.Height(hint)
		if remainingLines > hintHeight {
			lines = append(lines, hint, "")
			remainingLines -= hintHeight + 1
		}
	}
	if remainingLines <= 0 || len(m.tree) == 0 {
		return lines
	}

	start, end := visibleRange(len(m.tree), m.treeIndex, remainingLines)
	for idx := start; idx < end; idx++ {
		label := m.tree[idx].label()
		if contentWidth > 0 {
			label = truncateRunes(label, contentWidth)
		}
		if idx == m.treeIndex {
			label = selectedLineStyle.Render(label)
		}
		lines = append(lines, label)
	}
	return lines
}

func (m appModel) renderRightPane(width int, height int) string {
	topHeight, bottomHeight := splitRightPaneHeights(height)

	switch node := m.selectedTreeNode(); node.kind {
	case treeNodeMailbox:
		top := m.renderMessagesPane(width, topHeight, node.mailbox)
		bottom := m.renderDetailPane(width, bottomHeight)
		return lipgloss.JoinVertical(lipgloss.Left, top, bottom)
	case treeNodeAccount:
		top := m.renderAccountPane(width, topHeight, node.account)
		bottom := m.renderDetailPane(width, bottomHeight)
		return lipgloss.JoinVertical(lipgloss.Left, top, bottom)
	default:
		top := blurredBoxStyle.Width(max(1, width-boxFrameWidth)).Height(max(1, topHeight-boxFrameHeight)).Render(
			"Welcome\nCreate an account to populate the tree.\n\nThe worker is already running in the background.",
		)
		bottom := blurredBoxStyle.Width(max(1, width-boxFrameWidth)).Height(max(1, bottomHeight-boxFrameHeight)).Render(
			"Actions\n[a] create account\n[n] compose message\n[b] contacts\n[r] refresh\n[Ctrl+G] metrics\n[q] quit",
		)
		return lipgloss.JoinVertical(lipgloss.Left, top, bottom)
	}
}

func (m appModel) renderMessagesPane(width int, height int, mailbox svc.Mailbox) string {
	lines := []string{
		m.maybeFocusHint("Messages", m.focus == focusMessages),
		"",
		m.renderMessagesHeader(),
		mutedStyle.Render(strings.Repeat("-", max(8, min(72, width-boxFrameWidth-2)))),
	}
	innerHeight := max(1, height-boxFrameHeight)
	visibleHeight := max(1, innerHeight-len(lines))
	if len(m.messages) == 0 {
		lines = append(lines, mutedStyle.Render("No messages in this folder."))
	} else {
		start, end := visibleRange(len(m.messages), m.messageIndex, visibleHeight)
		for idx := start; idx < end; idx++ {
			line := m.renderMessageLine(m.messages[idx], mailbox)
			if mailbox == svc.MailboxInbox {
				if m.messages[idx].IsRead {
					line = readMessageStyle.Render(line)
				} else {
					line = unreadMessageStyle.Render(line)
				}
			} else {
				line = readMessageStyle.Render(line)
			}
			if idx == m.messageIndex {
				line = selectedLineStyle.Render(line)
			}
			lines = append(lines, line)
		}
	}
	style := blurredBoxStyle
	if m.focus == focusMessages {
		style = focusedBoxStyle
	}
	return style.Width(max(1, width-boxFrameWidth)).Height(max(1, height-boxFrameHeight)).Render(strings.Join(lines, "\n"))
}

func (m appModel) renderMessagesHeader() string {
	return messageHeaderStyle.Render(fmt.Sprintf(
		"%-19s  %-1s  %-8s  %-18s  %s",
		"Created",
		"N",
		"State",
		"Peer",
		"Preview",
	))
}

func (m appModel) renderAccountPane(width int, height int, account model.Account) string {
	lines := []string{m.maybeFocusHint("Account", false), ""}
	if m.overview == nil {
		lines = append(lines, mutedStyle.Render("Loading account summary..."))
	} else {
		lines = append(lines,
			fmt.Sprintf("Name:    %s", account.Name),
			fmt.Sprintf("Address: %s", shortAddress(account.Address)),
			fmt.Sprintf("Stream:  %s", account.StreamID.Hex()),
			fmt.Sprintf("Created: %s", formatLocalDateTime(account.CreatedAt)),
			fmt.Sprintf("Inbox:   %d", m.overview.InboxCount),
			fmt.Sprintf("Outbox:  %d", m.overview.OutboxCount),
		)
	}
	return blurredBoxStyle.Width(max(1, width-boxFrameWidth)).Height(max(1, height-boxFrameHeight)).Render(strings.Join(lines, "\n"))
}

func (m appModel) renderDetailPane(width int, height int) string {
	return blurredBoxStyle.
		Width(max(1, width-boxFrameWidth)).
		Height(max(1, height-boxFrameHeight)).
		Render(m.renderDetailViewport())
}

func (m appModel) renderDetailViewport() string {
	view := m.detail.View()
	if m.detail.TotalLineCount() <= m.detail.VisibleLineCount() {
		return view
	}

	lines := strings.Split(view, "\n")
	thumbTop, thumbHeight := scrollbarThumb(len(lines), m.detail.VisibleLineCount(), m.detail.TotalLineCount(), m.detail.ScrollPercent())
	for idx := range lines {
		character := detailScrollbarTrackStyle.Render(detailScrollbarTrack)
		if idx >= thumbTop && idx < thumbTop+thumbHeight {
			character = detailScrollbarThumbStyle.Render(detailScrollbarThumb)
		}
		lines[idx] += character
	}
	return strings.Join(lines, "\n")
}

func scrollbarThumb(trackHeight int, visibleLines int, totalLines int, scrollPercent float64) (int, int) {
	if trackHeight <= 0 {
		return 0, 0
	}
	if totalLines <= visibleLines || totalLines <= 0 {
		return 0, trackHeight
	}

	thumbHeight := max(1, trackHeight*visibleLines/totalLines)
	maxTop := max(0, trackHeight-thumbHeight)
	thumbTop := int(scrollPercent*float64(maxTop) + 0.5)
	if thumbTop < 0 {
		thumbTop = 0
	}
	if thumbTop > maxTop {
		thumbTop = maxTop
	}
	return thumbTop, thumbHeight
}

func (m appModel) renderStatusPane(width int, height int) string {
	innerWidth := max(1, width-boxFrameWidth)
	parts := []string{}
	if m.status != "" {
		parts = append(parts, m.status)
	} else {
		parts = append(parts, mutedStyle.Render("Idle."))
	}
	if m.errMsg != "" {
		parts = append(parts, errorStyle.Render("Error: "+m.errMsg))
	}
	if progressLines := m.renderSendingStatus(innerWidth); len(progressLines) > 0 {
		parts = append(parts, "", "PoW")
		parts = append(parts, progressLines...)
	} else {
		parts = append(parts, "", mutedStyle.Render("PoW idle."))
	}
	parts = append(parts, "", m.renderMainPeersLine())
	hint := "Tab panes. b contacts. Ctrl+G metrics. Ctrl+S sends."
	if m.selectedTreeNode().kind == treeNodeMailbox && m.focus == focusMessages {
		parts = append(parts, "", mutedStyle.Render(hint), mutedStyle.Render("PgUp/PgDn scroll details."))
	} else {
		parts = append(parts, "", mutedStyle.Render(hint))
	}
	return blurredBoxStyle.
		Width(innerWidth).
		Height(max(1, height-boxFrameHeight)).
		Render(statusStyle.Render(strings.Join(parts, "\n")))
}

func (m appModel) renderMainPeersLine() string {
	servers := "none"
	if len(m.runtime.ActiveServers) > 0 {
		servers = strings.Join(m.runtime.ActiveServers, ", ")
	}
	return fmt.Sprintf(
		"Peers: %d/%d\nMessagesInNetwork: %d\nServers: %s",
		m.runtime.ActivePeers,
		m.runtime.AllKnownPeers,
		m.runtime.TotalSyncedMessages,
		servers,
	)
}

func (m appModel) renderMetricsScreen() string {
	header := appTitleStyle.Render("DDM TUI") + "  " + mutedStyle.Render(m.workdir)
	parts := []string{
		"Metrics",
		"",
		mutedStyle.Render("Shows current values. Ctrl+G toggles this screen."),
	}
	if !m.metricsLastAt.IsZero() {
		parts = append(parts, mutedStyle.Render("Updated: "+formatLocalDateTime(m.metricsLastAt)))
	}
	if m.metricsErrMsg != "" {
		parts = append(parts, errorStyle.Render("Collect error: "+m.metricsErrMsg))
	}
	for _, spec := range tuiMetricSpecs {
		value, hasValue := m.metrics[spec.key]
		parts = append(parts, "", formatMetricLine(spec, value, hasValue))
	}

	bodyHeight := max(8, m.height-2)
	content := focusedBoxStyle.
		Width(max(1, m.width-boxFrameWidth)).
		Height(max(1, bodyHeight-boxFrameHeight)).
		Render(strings.Join(parts, "\n"))
	return lipgloss.JoinVertical(lipgloss.Left, header, content)
}

func (m appModel) renderModal() string {
	width := max(40, min(84, m.width-6))
	height := max(12, m.height-4)
	var body string
	switch m.modal {
	case modalNewAccount:
		body = m.renderNewAccountModal()
	case modalCompose:
		m.compose.setDimensions(width - 4)
		body = m.renderComposeModal()
	case modalContacts:
		body = m.renderContactsModal(width - 4)
	default:
		body = ""
	}
	modalContent := body
	if status := m.renderModalStatus(); status != "" {
		modalContent += "\n\n" + status
	}
	return lipgloss.Place(m.width, max(m.height, height), lipgloss.Center, lipgloss.Center, focusedBoxStyle.Width(width).Render(modalContent))
}

func (m appModel) renderNewAccountModal() string {
	nameLabel := mutedStyle.Render("Name")
	if m.newAccount.focus == newAccountFieldName {
		nameLabel = appTitleStyle.Render("Name")
	}
	return strings.Join([]string{
		"Create Account",
		"",
		"Press Enter to create a new local account.",
		"",
		nameLabel,
		m.newAccount.input.View(),
		m.newAccount.silentCheckboxLabel(),
		"",
		mutedStyle.Render("Tab changes field. Space toggles the checkbox. Blank name lets the service generate one. Esc cancels."),
	}, "\n")
}

func (m appModel) renderComposeModal() string {
	senderLabel := mutedStyle.Render("Sender")
	if m.compose.focus == composeFieldSender {
		senderLabel = appTitleStyle.Render("Sender")
	}
	typeLabel := mutedStyle.Render("Type")
	if m.compose.focus == composeFieldType {
		typeLabel = appTitleStyle.Render("Type")
	}
	recipientLabel := mutedStyle.Render("Recipient")
	if m.compose.focus == composeFieldRecipient {
		recipientLabel = appTitleStyle.Render("Recipient")
	}
	ttlLabel := mutedStyle.Render("TTL")
	if m.compose.focus == composeFieldTTL {
		ttlLabel = appTitleStyle.Render("TTL")
	}
	bodyLabel := mutedStyle.Render("Message")
	if m.compose.focus == composeFieldBody {
		bodyLabel = appTitleStyle.Render("Message")
	}

	lines := []string{
		"Compose Message",
		"",
		fmt.Sprintf("%s: %s", senderLabel, m.compose.senderLabel()),
		fmt.Sprintf("%s: %s", typeLabel, m.compose.messageType.String()),
		"",
		recipientLabel + ":",
		m.compose.recipient.View(),
		"",
		ttlLabel + ":",
		m.compose.ttl.View(),
		"",
		bodyLabel + ":",
		m.compose.body.View(),
		"",
		mutedStyle.Render("Tab moves fields. Left/Right changes sender or type. Ctrl+S submits. Esc cancels."),
	}
	return strings.Join(lines, "\n")
}

func (m appModel) renderContactsModal(width int) string {
	accountLabel := mutedStyle.Render("Account")
	if m.contacts.focus == contactsFieldAccount {
		accountLabel = appTitleStyle.Render("Account")
	}
	nameLabel := mutedStyle.Render("Name")
	if m.contacts.focus == contactsFieldName {
		nameLabel = appTitleStyle.Render("Name")
	}
	addressLabel := mutedStyle.Render("Address")
	if m.contacts.focus == contactsFieldAddress {
		addressLabel = appTitleStyle.Render("Address")
	}

	lines := []string{
		"Address Book",
		"",
		fmt.Sprintf("%s: %s", accountLabel, m.contacts.accountLabel()),
		"",
		nameLabel + ":",
		m.contacts.name.View(),
		"",
		addressLabel + ":",
		m.contacts.address.View(),
		"",
		"Contacts",
	}
	if len(m.contacts.contacts) == 0 {
		lines = append(lines, mutedStyle.Render("No contacts for this account."))
	} else {
		lines = append(lines, fmt.Sprintf("%-18s  %-24s  %-18s  %s", "Created", "Name", "Address", "Account"))
		lines = appendContactRows(lines, m.contacts.contacts, true, width)
		if hasUnapprovedContacts(m.contacts.contacts) {
			lines = append(lines, "", appTitleStyle.Render("Last contacts"))
			lines = appendContactRows(lines, m.contacts.contacts, false, width)
		}
	}
	lines = append(lines, "", mutedStyle.Render("Tab moves fields. Left/Right changes account. Ctrl+S or Enter saves. Esc closes."))
	return strings.Join(lines, "\n")
}

func appendContactRows(lines []string, contacts []model.Contact, approved bool, width int) []string {
	for _, contact := range contacts {
		if contact.Approved != approved {
			continue
		}
		lines = append(lines, fmt.Sprintf(
			"%-18s  %-24s  %-18s  %s",
			formatLocalDateTime(contact.CreatedAt),
			truncateRunes(formatContactName(contact), 24),
			shortAddress(contact.Address),
			shortAddress(contact.Account),
		))
		if len(lines) > max(12, width/2) {
			lines = append(lines, mutedStyle.Render("..."))
			break
		}
	}
	return lines
}

func hasUnapprovedContacts(contacts []model.Contact) bool {
	for _, contact := range contacts {
		if !contact.Approved {
			return true
		}
	}
	return false
}

func (m appModel) renderModalStatus() string {
	parts := make([]string, 0, 2)
	if m.errMsg != "" {
		parts = append(parts, errorStyle.Render(m.errMsg))
	}
	if m.status != "" {
		parts = append(parts, mutedStyle.Render(m.status))
	}
	return strings.Join(parts, "\n")
}

func (m appModel) renderSendingStatus(width int) []string {
	if m.runtime.PoW.Activity != pow.RuntimeActivitySending {
		return nil
	}
	barWidth := max(10, min(24, width-14))
	progress := clampProgress(m.runtime.PoW.Progress)
	progressPercent := progress * 100
	filled := int(progress * float64(barWidth))
	if filled > barWidth {
		filled = barWidth
	}
	spinner := sendingSpinnerFrames[m.spinnerFrame%len(sendingSpinnerFrames)]
	bar := "[" + strings.Repeat("#", filled) + strings.Repeat("-", barWidth-filled) + "]"
	label := fmt.Sprintf("sending %s  %.0f%%", spinner, progressPercent)
	return []string{
		mutedStyle.Render(label),
		mutedStyle.Render(bar),
	}
}

func (m appModel) maybeFocusHint(title string, focused bool) string {
	if focused {
		return appTitleStyle.Render(title)
	}
	return title
}

func (m appModel) renderMessageLine(message model.Message, mailbox svc.Mailbox) string {
	peer := message.SenderAddress
	readMarker := "R"
	if mailbox == svc.MailboxOutbox {
		peer = message.RecipientAddress
	} else if !message.IsRead {
		readMarker = "N"
	}
	peer = m.contactDisplayName(peer)
	preview := printablePayload(message.PayloadType, message.Payload)
	preview = strings.ReplaceAll(preview, "\n", " ")
	preview = truncateRunes(preview, 40)
	return fmt.Sprintf(
		"%-19s  %-1s  %-8s  %-18s  %s",
		formatLocalDateTime(message.CreatedAt),
		readMarker,
		message.State,
		shortAddress(peer),
		preview,
	)
}

func (m appModel) detailText() string {
	switch node := m.selectedTreeNode(); node.kind {
	case treeNodeMailbox:
		if len(m.messages) == 0 || m.messageIndex >= len(m.messages) {
			return "No message selected."
		}
		message := m.messages[m.messageIndex]
		return strings.Join([]string{
			fmt.Sprintf("ID:       %s", formatMessageIDAsUUID(message.ID.String())),
			fmt.Sprintf("State:    %s", message.State),
			fmt.Sprintf("Type:     %s", message.PayloadType.String()),
			fmt.Sprintf("From:     %s", m.contactDisplayName(message.SenderAddress)),
			fmt.Sprintf("To:       %s (stream: %s)", m.contactDisplayName(message.RecipientAddress), message.StreamID.Hex()),
			fmt.Sprintf("Created:  %s (TTL: %s)", formatLocalDateTime(message.CreatedAt), time.Duration(message.TTLSeconds)*time.Second),
			"",
			printablePayload(message.PayloadType, message.Payload),
		}, "\n")
	case treeNodeAccount:
		if m.overview == nil {
			return "Account details are loading."
		}
		return strings.Join([]string{
			fmt.Sprintf("Account:  %s", m.overview.Account.Name),
			fmt.Sprintf("Address:  %s", m.overview.Account.Address),
			fmt.Sprintf("Stream:   %s", m.overview.Account.StreamID.Hex()),
			fmt.Sprintf("Created:  %s", formatLocalDateTime(m.overview.Account.CreatedAt)),
			"",
			fmt.Sprintf("Inbox messages:  %d", m.overview.InboxCount),
			fmt.Sprintf("Outbox messages: %d", m.overview.OutboxCount),
			"",
			"Select inbox or outbox in the tree to inspect message history.",
		}, "\n")
	default:
		return "Create an account to begin."
	}
}

func (m appModel) contactDisplayName(address string) string {
	for _, contact := range m.messageContacts {
		if contact.Address == address && strings.TrimSpace(contact.Name) != "" {
			return formatContactName(contact)
		}
	}
	return address
}

func formatContactName(contact model.Contact) string {
	name := contact.Name
	if strings.TrimSpace(name) == "" {
		name = mutedStyle.Render("(unnamed)")
	}
	if isSilentContact(contact) {
		return "[S] " + name
	}
	return name
}

func isSilentContact(contact model.Contact) bool {
	address, err := proto.ParseAddress(contact.Address)
	return err == nil && !address.RequiresACK()
}

func formatLocalDateTime(t time.Time) string {
	return t.Local().Format(localDateTimeLayout)
}
