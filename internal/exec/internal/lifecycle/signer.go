package lifecycle

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/vislake/speed/pkg/log"
	"github.com/vislake/speed/pkg/sandbox"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/exec"
)

const defaultSignerPoll = 500 * time.Millisecond

// signerAttempts bounds runSigner. Repeating the key of an attempt that crashed before SetSigner
// reaches that attempt's helper, which may have ended since; one more key is then tried.
const signerAttempts = 2

// signerArgvs holds the signing helper's argv from each sandbox's last delivery in this process;
// an empty argv means the delivery has no helper.
type signerArgvs struct {
	mu sync.Mutex
	m  map[ids.SandboxID][]string
}

func (a *signerArgvs) set(id ids.SandboxID, argv []string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.m[id] = slices.Clone(argv)
}

func (a *signerArgvs) get(id ids.SandboxID) ([]string, bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	argv, ok := a.m[id]
	return slices.Clone(argv), ok
}

func (a *signerArgvs) drop(id ids.SandboxID) {
	a.mu.Lock()
	defer a.mu.Unlock()
	delete(a.m, id)
}

// signerKey is the idempotency key of the signing helper started after prev, the recorded
// helper's command id, or of the first one in the backend sandbox number seq when prev is empty.
// It is never a UUID, so it cannot equal the key of a caller's command.
func signerKey(prev string, seq int) string {
	if prev == "" {
		return "exec-signer-" + strconv.Itoa(seq)
	}
	return "exec-signer-after-" + prev
}

// EnsureRunning implements port.Signer. In the sandbox's turn and only for a running record, it
// starts the signing helper unless the recorded one runs in the current backend sandbox: with the
// argv of the last delivery in this process, or else the recorded helper's argv. Errors:
// exec.ErrNoSuchSandbox, tenant.ErrNoTenantInContext, and failures of the sandbox module or the
// records.
func (s *Service) EnsureRunning(ctx context.Context, id ids.SandboxID) error {
	rec, release, err := s.take(ctx, id)
	if err != nil {
		return err
	}
	defer release()
	if rec.State != StateRunning {
		return nil
	}
	argv, delivered := s.signers.get(id)
	if delivered && len(argv) == 0 {
		return nil
	}
	running, recorded, err := s.recordedSigner(ctx, rec)
	if err != nil || running {
		return err
	}
	if !delivered {
		argv = recorded
	}
	if len(argv) == 0 {
		return nil
	}
	return s.runSigner(ctx, rec, argv)
}

// startSigner keeps argv, the signing helper of the sandbox's delivery, and starts it in the
// record's current backend sandbox unless the recorded helper runs there. It runs in the caller's
// turn. A failure is logged and not returned.
func (s *Service) startSigner(ctx context.Context, id ids.SandboxID, argv []string) {
	s.signers.set(id, argv)
	if len(argv) == 0 {
		return
	}
	rec, err := s.resolve(ctx, exec.ByID(id))
	running := false
	if err == nil {
		running, _, err = s.recordedSigner(ctx, rec)
	}
	if err == nil && !running {
		err = s.runSigner(ctx, rec, argv)
	}
	if err != nil {
		log.FromContext(ctx).LogAttrs(ctx, slog.LevelWarn, "signing helper not started",
			slog.String("sandbox", string(id)), slog.String("cause", errorClass(err)))
	}
}

// recordedSigner reads the record's signing helper from the sandbox module: whether it runs in the
// current backend sandbox, and its argv. A helper the sandbox module no longer has does not run and
// has no argv.
func (s *Service) recordedSigner(ctx context.Context, rec SandboxRecord) (bool, []string, error) {
	if rec.SignerCommandID == "" {
		return false, nil, nil
	}
	c, err := s.cfg.Sandboxes.Command(ctx, rec.SignerCommandID)
	switch {
	case errors.Is(err, sandbox.ErrCommandNotFound):
		return false, nil, nil
	case err != nil:
		return false, nil, s.backendError(ctx, "read signer", rec.ID, err)
	}
	return c.State == sandbox.CommandRunning && c.SandboxID == rec.BackendID, c.Argv, nil
}

// runSigner starts argv as the record's signing helper in its current backend sandbox and records
// the command id.
func (s *Service) runSigner(ctx context.Context, rec SandboxRecord, argv []string) error {
	prev, seq := rec.SignerCommandID, 0
	if prev == "" {
		var err error
		if seq, err = s.backendSeq(ctx, rec); err != nil {
			return err
		}
	}
	for range signerAttempts {
		c, err := s.cfg.Sandboxes.Run(ctx, rec.BackendID, sandbox.CommandSpec{
			IdempotencyKey: signerKey(prev, seq),
			Argv:           argv,
			Dir:            sandbox.ScratchDir,
			NoTimeout:      true,
			NoOutput:       true,
		})
		if err != nil {
			return s.backendError(ctx, "start signer", rec.ID, err)
		}
		err = s.cfg.Records.Update(ctx, func(_ context.Context, tx RecordTx) error {
			return tx.SetSigner(rec.ID, c.ID)
		})
		if err != nil || c.State == sandbox.CommandRunning {
			return err
		}
		prev = c.ID
	}
	return fmt.Errorf("lifecycle: sandbox %s: no signing helper runs after %d attempts", rec.ID, signerAttempts)
}

// backendSeq returns the sequence number of the record's current backend sandbox.
func (s *Service) backendSeq(ctx context.Context, rec SandboxRecord) (int, error) {
	seq := 0
	err := s.cfg.Records.View(ctx, func(_ context.Context, tx RecordTx) error {
		bs, err := tx.Backends(rec.ID)
		if err != nil {
			return err
		}
		for _, b := range bs {
			if b.BackendID == rec.BackendID {
				seq = b.Seq
			}
		}
		if seq == 0 {
			return fmt.Errorf("lifecycle: sandbox %s has no backend sandbox %q", rec.ID, rec.BackendID)
		}
		return nil
	})
	return seq, err
}

// cancelSigner cancels the record's signing helper and waits until the sandbox module reports it
// ended or no longer has it, asking every s.signerPoll. It returns ctx's error when ctx ends first.
func (s *Service) cancelSigner(ctx context.Context, rec SandboxRecord) error {
	id := rec.SignerCommandID
	if id == "" {
		return nil
	}
	if err := s.cfg.Sandboxes.Cancel(ctx, id); err != nil {
		if errors.Is(err, sandbox.ErrCommandNotFound) {
			return nil
		}
		return s.backendError(ctx, "cancel signer", rec.ID, err)
	}
	for {
		c, err := s.cfg.Sandboxes.Command(ctx, id)
		switch {
		case errors.Is(err, sandbox.ErrCommandNotFound):
			return nil
		case err != nil:
			return s.backendError(ctx, "read signer", rec.ID, err)
		case c.State == sandbox.CommandFinished:
			return nil
		}
		t := s.cfg.Clock.NewTimer(s.signerPoll)
		select {
		case <-ctx.Done():
			t.Stop()
			return ctx.Err()
		case <-t.C():
		}
	}
}
