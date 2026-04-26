package main

import "fmt"

func (f *newAccountForm) toggleFocus() {
	if f.focus == newAccountFieldName {
		f.focus = newAccountFieldSilent
		f.input.Blur()
		return
	}
	f.focus = newAccountFieldName
	f.input.Focus()
}

func (f newAccountForm) silentCheckboxLabel() string {
	marker := " "
	if f.silent {
		marker = "x"
	}
	label := fmt.Sprintf("[%s] Silent account - no delivery receipts (more private; offline messages may expire).", marker)
	rendered := label
	if f.focus == newAccountFieldSilent {
		rendered = appTitleStyle.Render(label)
	}
	return rendered
}
