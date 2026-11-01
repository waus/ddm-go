package service

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"sync"

	"github.com/waus/ddm-go/pkg/encryption"
	"github.com/waus/ddm-go/pkg/model"
	"github.com/waus/ddm-go/pkg/proto"
)

type accountStorage interface {
	CreateAccount(context.Context, model.Account) (*model.Account, error)
	ListAccounts(context.Context) ([]model.Account, error)
}

type decryptedImportedMessage struct {
	account   model.Account
	decrypted proto.UnencryptedMessageData
}

type accountManager struct {
	storage accountStorage

	mu        sync.RWMutex
	byAddress map[string]model.Account
	byStream  map[proto.StreamID][]model.Account
}

func newAccountManager(ctx context.Context, storage accountStorage) (*accountManager, error) {
	if storage == nil {
		panic("account manager storage must not be nil")
	}
	accounts, err := storage.ListAccounts(ctx)
	if err != nil {
		return nil, err
	}
	m := &accountManager{storage: storage}
	m.reset(accounts)
	return m, nil
}

func (m *accountManager) CreateAccount(ctx context.Context, account model.Account) (*model.Account, error) {
	created, err := m.storage.CreateAccount(ctx, account)
	if err != nil {
		return nil, err
	}
	stored := cloneAccount(*created)

	m.mu.Lock()
	defer m.mu.Unlock()
	m.byAddress[stored.Address] = stored
	m.byStream[stored.StreamID] = append(m.byStream[stored.StreamID], stored)

	out := cloneAccount(stored)
	return &out, nil
}

func (m *accountManager) ListAccounts() []model.Account {
	m.mu.RLock()
	defer m.mu.RUnlock()

	out := make([]model.Account, 0, len(m.byAddress))
	for _, account := range m.byAddress {
		out = append(out, cloneAccount(account))
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].ID < out[j].ID
	})
	return out
}

func (m *accountManager) AccountByAddress(address string) (*model.Account, bool) {
	normalized := strings.TrimSpace(address)
	if normalized == "" {
		return nil, false
	}

	m.mu.RLock()
	account, ok := m.byAddress[normalized]
	m.mu.RUnlock()
	if !ok {
		return nil, false
	}
	out := cloneAccount(account)
	return &out, true
}

func (m *accountManager) DecryptImportedMessage(encrypted proto.EncryptedMessage) (decryptedImportedMessage, bool) {
	m.mu.RLock()
	accounts := append([]model.Account(nil), m.byStream[encrypted.StreamNumber]...)
	m.mu.RUnlock()

	for _, account := range accounts {
		plaintext, err := encryption.DecryptWithPrivateKey(account.PrivateKey, encrypted.Payload)
		if err != nil {
			continue
		}
		decrypted, err := (proto.UnencryptedMessageData{}).FromBytes(plaintext)
		if err != nil {
			continue
		}
		if err := decrypted.Validate(); err != nil {
			continue
		}
		return decryptedImportedMessage{
			account:   cloneAccount(account),
			decrypted: decrypted,
		}, true
	}
	return decryptedImportedMessage{}, false
}

func (m *accountManager) reset(accounts []model.Account) {
	m.byAddress = make(map[string]model.Account, len(accounts))
	m.byStream = make(map[proto.StreamID][]model.Account)
	for _, account := range accounts {
		stored := cloneAccount(account)
		if strings.TrimSpace(stored.Address) == "" {
			panic(fmt.Sprintf("stored account %d has empty address", stored.ID))
		}
		m.byAddress[stored.Address] = stored
		m.byStream[stored.StreamID] = append(m.byStream[stored.StreamID], stored)
	}
}

func cloneAccount(account model.Account) model.Account {
	account.PublicKey = append([]byte(nil), account.PublicKey...)
	account.PrivateKey = append([]byte(nil), account.PrivateKey...)
	return account
}
