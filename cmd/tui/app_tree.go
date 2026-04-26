package main

import (
	"strings"

	"github.com/waus/ddm-go/pkg/model"
	svc "github.com/waus/ddm-go/pkg/service"
)

func buildTree(accounts []model.Account) []treeNode {
	tree := []treeNode{{kind: treeNodeCreateAccount}}
	for _, account := range accounts {
		accountCopy := account
		tree = append(tree,
			treeNode{kind: treeNodeAccount, account: accountCopy},
			treeNode{kind: treeNodeMailbox, account: accountCopy, mailbox: svc.MailboxInbox},
			treeNode{kind: treeNodeMailbox, account: accountCopy, mailbox: svc.MailboxOutbox},
		)
	}
	return tree
}

func resolveSelection(accounts []model.Account, selectionKey string) (string, *model.Account, svc.Mailbox) {
	if len(accounts) == 0 {
		return "create", nil, ""
	}
	if selectionKey == "" {
		account := accounts[0]
		return treeNode{kind: treeNodeAccount, account: account}.key(), &account, ""
	}
	if selectionKey == "create" {
		return selectionKey, nil, ""
	}
	if strings.HasPrefix(selectionKey, "account:") {
		address := strings.TrimPrefix(selectionKey, "account:")
		for _, account := range accounts {
			if account.Address == address {
				accountCopy := account
				return selectionKey, &accountCopy, ""
			}
		}
	}
	if strings.HasPrefix(selectionKey, "mailbox:") {
		parts := strings.SplitN(strings.TrimPrefix(selectionKey, "mailbox:"), ":", 2)
		if len(parts) == 2 {
			for _, account := range accounts {
				if account.Address == parts[0] {
					mailbox := svc.Mailbox(parts[1])
					if mailbox == svc.MailboxInbox || mailbox == svc.MailboxOutbox {
						accountCopy := account
						return selectionKey, &accountCopy, mailbox
					}
				}
			}
		}
	}
	account := accounts[0]
	return treeNode{kind: treeNodeAccount, account: account}.key(), &account, ""
}

func indexTreeByKey(tree []treeNode, key string) int {
	for idx, node := range tree {
		if node.key() == key {
			return idx
		}
	}
	return -1
}

func indexMessageByID(messages []model.Message, messageID string) int {
	for idx, message := range messages {
		if message.ID.String() == messageID {
			return idx
		}
	}
	return -1
}

func paneLeftWidth(totalWidth int) int {
	return min(42, max(minLeftPaneWidth, totalWidth/3))
}

func splitPaneHeights(totalHeight int) (int, int) {
	if totalHeight <= 1 {
		return 1, 1
	}
	topHeight := totalHeight / 2
	if topHeight < 1 {
		topHeight = 1
	}
	bottomHeight := totalHeight - topHeight
	if bottomHeight < 1 {
		bottomHeight = 1
		topHeight = totalHeight - bottomHeight
		if topHeight < 1 {
			topHeight = 1
		}
	}
	return topHeight, bottomHeight
}

func splitLeftPaneHeights(totalHeight int) (int, int) {
	return splitPaneHeights(totalHeight)
}

func splitRightPaneHeights(totalHeight int) (int, int) {
	return splitPaneHeights(totalHeight)
}

func visibleRange(total int, selected int, capacity int) (int, int) {
	if total <= capacity {
		return 0, total
	}
	start := max(0, selected-capacity/2)
	end := start + capacity
	if end > total {
		end = total
		start = end - capacity
	}
	return start, end
}

func (n treeNode) key() string {
	switch n.kind {
	case treeNodeCreateAccount:
		return "create"
	case treeNodeAccount:
		return "account:" + n.account.Address
	case treeNodeMailbox:
		return "mailbox:" + n.account.Address + ":" + string(n.mailbox)
	default:
		return "unknown"
	}
}

func (n treeNode) label() string {
	switch n.kind {
	case treeNodeCreateAccount:
		return "+ New account"
	case treeNodeAccount:
		return n.account.Name
	case treeNodeMailbox:
		return "  " + string(n.mailbox)
	default:
		return "unknown"
	}
}
