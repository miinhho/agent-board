package bootstrapartifact

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"unicode/utf8"

	"github.com/miinhho/agent-board/internal/access"
	accessstorage "github.com/miinhho/agent-board/internal/access/storage"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/sqlitestate"
	"golang.org/x/sys/unix"
)

const enrollmentPath = "/etc/agent-board/access-enrollment.json"

type enrollment struct {
	Purpose, Database, Artifacts, IdentityFile, IdentityPin string
	AuthorityID, RequestID, Administrator, CredentialID     string
	OperatorUID                                             uint32
}

var errEnrollment = errors.New("enrollment-input")

// Enroll runs only the phase authorized by the root-owned deployment record.
// The caller cannot substitute a database, administrator, or age recipient.
func Enroll(ctx context.Context, phase string, out io.Writer) error {
	if phase != "initialize-store" && phase != "stage" && phase != "commit" {
		return errors.New("arguments-invalid")
	}
	if !trustedParent(enrollmentPath) {
		return errEnrollment
	}
	data, err := readInput(enrollmentPath, 8<<10, false)
	if err != nil {
		return err
	}
	var rec enrollment
	if !rec.decode(data) {
		return errEnrollment
	}
	uid, effective, saved := unix.Getresuid()
	if rec.Purpose != phase || uid == 0 || uid != effective || uid != saved ||
		rec.OperatorUID != uint32(uid) || !absolute(rec.Database) || !trustedParent(filepath.Dir(rec.Database)) {
		return errEnrollment
	}
	return rec.run(ctx, out)
}

// Do not interpret two competing authorization fields using last-wins or
// case-insensitive matching, even in an otherwise trusted supervisor record.
func (rec *enrollment) decode(data []byte) bool {
	fields := map[string]any{
		"purpose": &rec.Purpose, "operator_uid": &rec.OperatorUID, "database": &rec.Database,
		"artifacts": &rec.Artifacts, "identity_file": &rec.IdentityFile, "identity_sha256": &rec.IdentityPin,
		"authority_id": &rec.AuthorityID, "request_id": &rec.RequestID, "administrator": &rec.Administrator, "credential_id": &rec.CredentialID,
	}
	d := json.NewDecoder(bytes.NewReader(data))
	if token, err := d.Token(); !utf8.Valid(data) || err != nil || token != json.Delim('{') {
		return false
	}
	for d.More() {
		token, err := d.Token()
		name, ok := token.(string)
		if err != nil || !ok || fields[name] == nil || d.Decode(fields[name]) != nil {
			return false
		}
		delete(fields, name)
	}
	token, err := d.Token()
	return err == nil && token == json.Delim('}') && d.Decode(new(any)) == io.EOF
}

func (rec enrollment) run(ctx context.Context, out io.Writer) error {
	guard, err := sqlitestate.Hold(rec.Database)
	if err != nil {
		return errors.New("state-unavailable")
	}
	defer func() { _ = guard.Close() }()
	if rec.Purpose == "initialize-store" {
		return initialize(ctx, rec.Database, out)
	}
	intent := access.BootstrapIntent{AuthorityID: rec.AuthorityID, RequestID: rec.RequestID,
		Principal: identity.Principal{Kind: identity.User, SubjectID: rec.Administrator}, CredentialID: rec.CredentialID}
	store, err := accessstorage.OpenInstalledSQLite(ctx, rec.Database, rec.AuthorityID)
	if errors.Is(err, access.ErrAuthorityMismatch) {
		return errors.New("authority-mismatch")
	}
	if err != nil {
		return errors.New("store-unavailable")
	}
	defer func() { _ = store.Close() }()
	if !absolute(rec.Artifacts) || !trustedParent(rec.Artifacts) || !absolute(rec.IdentityFile) {
		return errEnrollment
	}
	dir, err := openPrivateDir(rec.Artifacts)
	if err != nil {
		return err
	}
	defer func() { _ = dir.Close() }()
	artInfo, err := dir.Stat()
	dbDir, dbErr := os.Stat(filepath.Dir(rec.Database))
	if err != nil || dbErr != nil || os.SameFile(artInfo, dbDir) {
		return errEnrollment
	}
	key, err := readInput(rec.IdentityFile, maxIdentityBytes, true)
	if err != nil {
		return err
	}
	defer clear(key)
	digest := sha256.Sum256(key)
	if hex.EncodeToString(digest[:]) != rec.IdentityPin {
		return errEnrollment
	}
	if rec.Purpose == "stage" {
		if err := store.CheckEnrolled(ctx); err == nil {
			return errors.New("enrollment-superseded")
		} else if !errors.Is(err, access.ErrBootstrapRequired) {
			return errors.New("enrollment-history")
		}
		return Stage(dir, key, intent)
	}
	stage, bearer, err := Load(dir, key, intent)
	if err != nil {
		return err
	}
	result, err := store.Bootstrap(ctx, intent, stage, bearer)
	if errors.Is(err, access.ErrBootstrapHistory) {
		return errors.New("enrollment-history")
	}
	if err != nil {
		return errors.New("enrollment-failed")
	}
	if result.State != access.BootstrapCommitted {
		return errors.New("enrollment-superseded")
	}
	if json.NewEncoder(out).Encode(result.Receipt) != nil {
		return errors.New("receipt-output")
	}
	return nil
}

func initialize(ctx context.Context, database string, out io.Writer) error {
	if _, err := os.Lstat(database); !errors.Is(err, os.ErrNotExist) {
		return errors.New("store-exists")
	}
	store, err := accessstorage.OpenSQLite(ctx, database)
	if err != nil {
		return errors.New("store-unavailable")
	}
	id := store.AuthorityID()
	if store.Close() != nil {
		return errors.New("store-unavailable")
	}
	file, err := os.Open(database)
	if err != nil {
		return errors.New("store-unavailable")
	}
	defer func() { _ = file.Close() }()
	if file.Sync() != nil {
		return errors.New("store-unavailable")
	}
	dir, err := os.Open(filepath.Dir(database))
	if err != nil {
		return errors.New("store-unavailable")
	}
	defer func() { _ = dir.Close() }()
	if dir.Sync() != nil {
		return errors.New("store-unavailable")
	}
	if json.NewEncoder(out).Encode(struct {
		AuthorityID string `json:"authority_id"`
	}{id}) != nil {
		return errors.New("receipt-output")
	}
	return nil
}

func absolute(path string) bool {
	return filepath.IsAbs(path) && filepath.Clean(path) == path && path != "/"
}

// Resolve only through root-owned directories which the enrollment operator
// cannot rename or rewrite. No mount type, inode enrollment, or PID is needed.
func trustedParent(path string) bool {
	for p := filepath.Dir(path); ; p = filepath.Dir(p) {
		var st unix.Stat_t
		if unix.Lstat(p, &st) != nil || st.Uid != 0 || st.Mode&unix.S_IFMT != unix.S_IFDIR || st.Mode&0022 != 0 {
			return false
		}
		if p == "/" {
			return true
		}
	}
}

func openPrivateDir(path string) (*os.File, error) {
	fd, err := unix.Open(path, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, errEnrollment
	}
	var st unix.Stat_t
	if unix.Fstat(fd, &st) != nil || st.Uid != uint32(os.Geteuid()) || st.Mode&0777 != 0700 {
		_ = unix.Close(fd)
		return nil, errEnrollment
	}
	return os.NewFile(uintptr(fd), path), nil
}

func readInput(path string, limit int, secret bool) ([]byte, error) {
	fd, err := unix.Open(path, unix.O_RDONLY|unix.O_NONBLOCK|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, errEnrollment
	}
	file := os.NewFile(uintptr(fd), path)
	defer func() { _ = file.Close() }()
	var st unix.Stat_t
	if unix.Fstat(fd, &st) != nil || st.Mode&unix.S_IFMT != unix.S_IFREG || st.Uid != 0 || st.Nlink != 1 || st.Mode&0022 != 0 {
		return nil, errEnrollment
	}
	if secret {
		gid, effective, saved := unix.Getresgid()
		if gid == 0 || gid != effective || gid != saved || st.Mode&0777 != 0440 || st.Gid != uint32(gid) {
			return nil, errEnrollment
		}
		// Group mode bits alone are only the mask for an extended ACL;
		// another named user must not also be able to read the identity.
		if _, err := unix.Fgetxattr(fd, "system.posix_acl_access", nil); err != unix.ENODATA && err != unix.ENOTSUP {
			return nil, errEnrollment
		}
	}
	data, err := io.ReadAll(io.LimitReader(file, int64(limit+1)))
	if err != nil || len(data) == 0 || len(data) > limit {
		clear(data)
		return nil, errEnrollment
	}
	return data, nil
}
