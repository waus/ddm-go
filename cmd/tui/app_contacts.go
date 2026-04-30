package main

import (
	"fmt"

	"github.com/charmbracelet/bubbles/textinput"
	"github.com/waus/ddm-go/pkg/model"
)

const (
	contactsFieldAccount = iota
	contactsFieldName
	contactsFieldAddress
)

func newContactsForm(accounts []model.Account, preferredAddress string) contactsForm {
	nameInput := textinput.New()
	nameInput.Placeholder = "Name"
	nameInput.CharLimit = 128
	nameInput.Prompt = "> "

	addressInput := textinput.New()
	addressInput.Placeholder = "Address"
	addressInput.CharLimit = 256
	addressInput.Prompt = "> "

	form := contactsForm{
		accounts: append([]model.Account(nil), accounts...),
		name:     nameInput,
		address:  addressInput,
		focus:    contactsFieldName,
	}
	for idx, account := range accounts {
		if account.Address == preferredAddress {
			form.accountIndex = idx
			break
		}
	}
	form.applyFocus()
	return form
}

func (f *contactsForm) setContacts(contacts []model.Contact) {
	f.contacts = append([]model.Contact(nil), contacts...)
}

func (f *contactsForm) advanceFocus(delta int) {
	fieldCount := contactsFieldAddress + 1
	next := (f.focus + delta + fieldCount) % fieldCount
	f.focus = next
	f.applyFocus()
}

func (f *contactsForm) applyFocus() {
	f.name.Blur()
	f.address.Blur()
	switch f.focus {
	case contactsFieldName:
		f.name.Focus()
	case contactsFieldAddress:
		f.address.Focus()
	}
}

func (f *contactsForm) moveAccount(delta int) {
	if len(f.accounts) == 0 {
		return
	}
	count := len(f.accounts)
	f.accountIndex = (f.accountIndex + delta + count) % count
}

func (f contactsForm) account() (model.Account, bool) {
	if len(f.accounts) == 0 || f.accountIndex < 0 || f.accountIndex >= len(f.accounts) {
		return model.Account{}, false
	}
	return f.accounts[f.accountIndex], true
}

func (f contactsForm) accountLabel() string {
	account, ok := f.account()
	if !ok {
		return "(no account)"
	}
	return fmt.Sprintf("%s <%s>", account.Name, shortAddress(account.Address))
}
