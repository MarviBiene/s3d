package sqlite

import (
	"path/filepath"
	"testing"

	"github.com/SiaFoundation/s3d/s3"
	"github.com/SiaFoundation/s3d/sia/objects"
	"go.uber.org/zap/zaptest"
)

// The fork used schema 15 before the Foundation sync. Track a pinned
// object across both the upgrade and the repacker's metadata transaction.
func TestRepackAfterForkUpgrade(t *testing.T) {
	log := zaptest.NewLogger(t)
	path := filepath.Join(t.TempDir(), "s3d.sqlite3")
	old := initDBVersion(t, path, 15, log)
	source := newTestObject()
	err := old.transaction(func(tx *txn) error {
		if err := upsertSiaObject(tx, source); err != nil {
			return err
		}
		_, err := tx.Exec(`INSERT INTO objects
			(bucket_id, name, seq, content_md5, metadata, size, updated_at, sia_object_id)
			VALUES (1, 'repack', 1, zeroblob(16), '{}', 1, 0, $1)`, sqlHash256(source.ID()))
		return err
	})
	if err != nil {
		t.Fatal(err)
	} else if err := old.Close(); err != nil {
		t.Fatal(err)
	}

	db, err := OpenDatabase(path, log)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if db.DBVersion() != SchemaVersion() {
		t.Fatal("schema upgrade incomplete")
	}
	snap, err := db.RepackSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	if len(snap.Slabs) != 1 || len(snap.Slabs[0].ObjectRefs) != 1 {
		t.Fatalf("unexpected slab references: %+v", snap)
	}
	ref := snap.Slabs[0].ObjectRefs[0]
	if !ref.Ready || ref.ID != source.ID() || ref.Size != 1 {
		t.Fatalf("unexpected repack source: %+v", ref)
	}
	if obj, err := db.SiaObject(ref.ID); err != nil || obj.Sealed.ID() != ref.ID {
		t.Fatalf("read migrated source: %v", err)
	}

	tags := s3.TagSet{{Key: "test", Value: "preserved"}}
	if _, err := db.PutObjectTagging(1, "repack", s3.NoVersion(), tags); err != nil {
		t.Fatal(err)
	}
	replacement := newTestObject()
	if err := db.ReplaceSiaObjects([]objects.RepackReplacement{{OldID: ref.ID, New: replacement}}); err != nil {
		t.Fatal(err)
	}
	obj, err := db.GetObject(1, "repack", s3.NoVersion(), nil)
	if err != nil || obj.SiaObject == nil || obj.SiaObject.ID != replacement.ID() {
		t.Fatalf("read replacement: %v", err)
	}
	tagging, err := db.GetObjectTagging(1, "repack", s3.NoVersion())
	if err != nil || len(tagging.Tags) != 1 || tagging.Tags[0] != tags[0] {
		t.Fatalf("object tags lost during repack: %v", err)
	}
}
