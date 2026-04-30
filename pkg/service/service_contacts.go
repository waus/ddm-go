package service

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/waus/ddm-go/pkg/model"
	"github.com/waus/ddm-go/pkg/proto"
)

func (a *App) AddContact(ctx context.Context, account model.Account, name string, address proto.Address) (*model.Contact, error) {
	localAccount, err := a.requireLocalAccount(ctx, account.Address)
	if err != nil {
		return nil, err
	}
	return a.storage.UpsertContact(ctx, model.Contact{
		Address:          address.String(),
		Account:          localAccount.Address,
		Name:             strings.TrimSpace(name),
		Approved:         true,
		LastDeliveryTime: "",
		Trust:            0,
		CreatedAt:        time.Now().UTC(),
		UpdatedAt:        time.Now().UTC(),
	})
}

func (a *App) ListContacts(ctx context.Context, account model.Account) ([]model.Contact, error) {
	localAccount, err := a.requireLocalAccount(ctx, account.Address)
	if err != nil {
		return nil, err
	}
	return a.storage.ListContacts(ctx, localAccount.Address)
}

func (a *App) ensureDiscoveredContact(ctx context.Context, account string, address string) error {
	if strings.TrimSpace(account) == "" {
		return fmt.Errorf("contact account must not be empty")
	}
	parsed, err := proto.ParseAddress(address)
	if err != nil {
		return fmt.Errorf("contact address: %w", err)
	}
	_, err = a.storage.UpsertContact(ctx, model.Contact{
		Address:          parsed.String(),
		Account:          strings.TrimSpace(account),
		Name:             "",
		Approved:         false,
		LastDeliveryTime: "",
		Trust:            0,
		CreatedAt:        time.Now().UTC(),
		UpdatedAt:        time.Now().UTC(),
	})
	return err
}
