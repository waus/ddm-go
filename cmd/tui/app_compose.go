package main

import (
	"fmt"

	"github.com/waus/ddm-go/pkg/model"
	"github.com/waus/ddm-go/pkg/proto"

	"github.com/charmbracelet/bubbles/textarea"
	"github.com/charmbracelet/bubbles/textinput"
)

func newComposeForm(accounts []model.Account, preferredAddress string) composeForm {
	recipient := textinput.New()
	recipient.Placeholder = "Recipient address"
	recipient.Prompt = "> "
	recipient.CharLimit = 512

	ttl := textinput.New()
	ttl.Placeholder = defaultMessageTTL.String()
	ttl.Prompt = "> "
	ttl.SetValue(defaultMessageTTL.String())

	body := textarea.New()
	body.Placeholder = "Message body"
	body.SetHeight(8)
	body.ShowLineNumbers = false
	body.KeyMap.InsertNewline.SetEnabled(true)

	form := composeForm{
		accounts:    append([]model.Account(nil), accounts...),
		senderIndex: 0,
		messageType: proto.MessageTypePlain,
		focus:       composeFieldRecipient,
		recipient:   recipient,
		ttl:         ttl,
		body:        body,
	}
	if preferredAddress != "" {
		for idx, account := range accounts {
			if account.Address == preferredAddress {
				form.senderIndex = idx
				break
			}
		}
	}
	form.applyFocus()
	return form
}

func (f *composeForm) setDimensions(width int) {
	inputWidth := max(24, width-8)
	f.recipient.Width = inputWidth
	f.ttl.Width = min(24, inputWidth)
	f.body.SetWidth(inputWidth)
}

func (f *composeForm) advanceFocus(delta int) {
	fieldCount := int(composeFieldBody) + 1
	next := (int(f.focus) + delta + fieldCount) % fieldCount
	f.focus = composeField(next)
	f.applyFocus()
}

func (f *composeForm) applyFocus() {
	f.recipient.Blur()
	f.ttl.Blur()
	f.body.Blur()
	switch f.focus {
	case composeFieldRecipient:
		f.recipient.Focus()
	case composeFieldTTL:
		f.ttl.Focus()
	case composeFieldBody:
		f.body.Focus()
	}
}

func (f *composeForm) moveSender(delta int) {
	if len(f.accounts) == 0 {
		return
	}
	count := len(f.accounts)
	f.senderIndex = (f.senderIndex + delta + count) % count
}

func (f *composeForm) toggleMessageType() {
	if f.messageType == proto.MessageTypePlain {
		f.messageType = proto.MessageTypeMarkdown
		return
	}
	f.messageType = proto.MessageTypePlain
}

func (f composeForm) sender() (model.Account, bool) {
	if len(f.accounts) == 0 || f.senderIndex < 0 || f.senderIndex >= len(f.accounts) {
		return model.Account{}, false
	}
	return f.accounts[f.senderIndex], true
}

func (f composeForm) senderLabel() string {
	sender, ok := f.sender()
	if !ok {
		return "(no account)"
	}
	return fmt.Sprintf("%s <%s>", sender.Name, shortAddress(sender.Address))
}
