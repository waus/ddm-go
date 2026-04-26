package main

import (
	"testing"

	"github.com/waus/ddm-go/pkg/model"
	svc "github.com/waus/ddm-go/pkg/service"

	"github.com/google/uuid"
)

func TestSyncReadTrackingStartsOncePerVisibleUnreadInboxMessage(t *testing.T) {
	messageID := uuid.New()
	app := appModel{
		width:  120,
		height: 40,
		tree: []treeNode{{
			kind:    treeNodeMailbox,
			account: model.Account{Address: "receiver"},
			mailbox: svc.MailboxInbox,
		}},
		accounts: []model.Account{{Address: "receiver"}},
		messages: []model.Message{{
			ID:               messageID,
			RecipientAddress: "receiver",
			IsRead:           false,
		}},
	}

	cmd := app.syncReadTracking()
	if cmd == nil {
		t.Fatal("expected unread inbox message to start read timer")
	}
	msg, ok := cmd().(messageReadDueMsg)
	if !ok {
		t.Fatalf("timer command produced %T, want messageReadDueMsg", cmd())
	}
	if msg.messageID != messageID {
		t.Fatalf("timer message id = %s, want %s", msg.messageID, messageID)
	}

	if cmd := app.syncReadTracking(); cmd != nil {
		t.Fatal("expected same unread selection to keep existing timer")
	}
}

func TestSyncReadTrackingClearsWhenMessageIsHidden(t *testing.T) {
	messageID := uuid.New()
	app := appModel{
		width:  120,
		height: 40,
		tree: []treeNode{{
			kind:    treeNodeMailbox,
			account: model.Account{Address: "receiver"},
			mailbox: svc.MailboxInbox,
		}},
		accounts: []model.Account{{Address: "receiver"}},
		messages: []model.Message{{
			ID:               messageID,
			RecipientAddress: "receiver",
			IsRead:           false,
		}},
	}

	if cmd := app.syncReadTracking(); cmd == nil {
		t.Fatal("expected initial timer command")
	}

	app.modal = modalCompose
	if cmd := app.syncReadTracking(); cmd != nil {
		t.Fatal("expected hidden message to stop scheduling read timer")
	}
	if app.pendingReadMessageID != uuid.Nil {
		t.Fatalf("pending read message id = %s, want nil", app.pendingReadMessageID)
	}
}
