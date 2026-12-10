package rest

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/longhorn/sparse-tools/sparse"
	"github.com/longhorn/sparse-tools/types"
)

type stubCloseFileIO struct {
	sparse.FileIoProcessor
	closeErr error
}

func (s *stubCloseFileIO) Close() error {
	return s.closeErr
}

func TestSyncServerCloseReportsErrorAndDropsChecksum(t *testing.T) {
	dir := t.TempDir()
	dataPath := filepath.Join(dir, "volume-snap-test.img")
	checksumPath := dataPath + types.DiskChecksumSuffix
	if err := os.WriteFile(dataPath, []byte("data"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(checksumPath, []byte("stale"), 0600); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	srv := &SyncServer{
		filePath:   dataPath,
		fileIo:     &stubCloseFileIO{closeErr: errors.New("fsync EIO")},
		cancelFunc: cancel,
	}

	req := httptest.NewRequest(http.MethodPost, "/v1-ssync/close?checksumMethod=sha512&checksum=abc", nil)
	rec := httptest.NewRecorder()
	srv.close(rec, req)

	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("expected status 500 on close error, got %d", rec.Code)
	}
	if _, err := os.Stat(checksumPath); !os.IsNotExist(err) {
		t.Fatalf("expected checksum file to be removed on close error, got err=%v", err)
	}
	if ctx.Err() == nil {
		t.Fatalf("expected cancelFunc to be called on close error")
	}
}
