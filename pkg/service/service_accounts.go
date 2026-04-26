package service

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/waus/ddm-go/pkg/db"
	"github.com/waus/ddm-go/pkg/encryption"
	"github.com/waus/ddm-go/pkg/model"
	"github.com/waus/ddm-go/pkg/proto"

	"github.com/google/uuid"
)

// CreateAccount creates a new local account.
func (a *App) CreateAccount(ctx context.Context, accountName string) (*model.Account, error) {
	return a.CreateAccountWithPolicy(ctx, accountName, 0)
}

// CreateAccountWithPolicy creates a new local account with an explicit address policy.
func (a *App) CreateAccountWithPolicy(ctx context.Context, accountName string, policy uint8) (*model.Account, error) {
	accountName = strings.TrimSpace(accountName)
	if accountName == "" {
		accountName = fmt.Sprintf("account-%d", time.Now().UTC().UnixNano())
	}
	publicKey, privateKey, err := encryption.NewAccountKeys()
	if err != nil {
		return nil, err
	}
	address, err := proto.NewAddressV1(publicKey, policy)
	if err != nil {
		return nil, err
	}
	account, err := a.storage.CreateAccount(ctx, model.Account{
		Name:       accountName,
		Address:    address.String(),
		PublicKey:  publicKey,
		PrivateKey: privateKey,
		StreamID:   address.StreamID(),
		CreatedAt:  time.Now().UTC(),
	})
	if err != nil {
		if errors.Is(err, db.ErrAccountNameExists) {
			return nil, fmt.Errorf("account name %q already exists", accountName)
		}
		return nil, err
	}
	return account, nil
}

// ListAccounts returns local accounts.
func (a *App) ListAccounts(ctx context.Context) ([]model.Account, error) {
	return a.storage.ListAccounts(ctx)
}

func (a *App) GetAccountOverview(ctx context.Context, account model.Account) (AccountOverview, error) {
	localAccount, err := a.requireLocalAccount(ctx, account.Address)
	if err != nil {
		return AccountOverview{}, err
	}
	inboxCount, err := a.storage.CountMessagesByRecipientAddress(ctx, localAccount.Address)
	if err != nil {
		return AccountOverview{}, err
	}
	outboxCount, err := a.storage.CountMessagesBySenderAddress(ctx, localAccount.Address)
	if err != nil {
		return AccountOverview{}, err
	}
	return AccountOverview{
		Account:     *localAccount,
		InboxCount:  inboxCount,
		OutboxCount: outboxCount,
	}, nil
}

func (a *App) ListMailboxMessages(ctx context.Context, account model.Account, mailbox Mailbox) ([]model.Message, error) {
	localAccount, err := a.requireLocalAccount(ctx, account.Address)
	if err != nil {
		return nil, err
	}
	switch mailbox {
	case MailboxInbox:
		return a.storage.ListMessagesByRecipientAddress(ctx, localAccount.Address)
	case MailboxOutbox:
		return a.storage.ListMessagesBySenderAddress(ctx, localAccount.Address)
	default:
		return nil, fmt.Errorf("unsupported mailbox %q", mailbox)
	}
}

func (a *App) MarkMessageRead(ctx context.Context, account model.Account, messageID uuid.UUID) error {
	localAccount, err := a.requireLocalAccount(ctx, account.Address)
	if err != nil {
		return err
	}
	message, err := a.storage.GetMessageByID(ctx, messageID)
	if err != nil {
		return err
	}
	if message == nil {
		return fmt.Errorf("message %s not found", messageID)
	}
	if strings.TrimSpace(message.RecipientAddress) != localAccount.Address {
		return fmt.Errorf("message %s does not belong to inbox account %s", messageID, localAccount.Address)
	}
	if message.IsRead {
		return nil
	}
	return a.storage.MarkMessageRead(ctx, messageID)
}

func (a *App) requireLocalAccount(ctx context.Context, address string) (*model.Account, error) {
	address = strings.TrimSpace(address)
	if address == "" {
		return nil, fmt.Errorf("account address must not be empty")
	}
	account, err := a.storage.GetAccountByAddress(ctx, address)
	if err != nil {
		return nil, err
	}
	if account == nil {
		return nil, fmt.Errorf("account address %q not found in local db", address)
	}
	return account, nil
}
