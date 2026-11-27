package agentpkg

import (
	"archive/tar"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path"
	"path/filepath"
	"strings"

	digest "github.com/opencontainers/go-digest"
	"github.com/opencontainers/image-spec/specs-go"
	oci "github.com/opencontainers/image-spec/specs-go/v1"
)

const (
	ArtifactType    = "application/vnd.a8s.package.v2"
	ConfigMediaType = "application/vnd.a8s.package.config.v2+json"
	LayerMediaType  = "application/vnd.a8s.package.content.v2.tar"
	LayoutTag       = "package"
	maxArchiveBytes = MaxPackageBytes + MaxFiles*4096 + 1024
)

// Package describes the verified manifest and its two distinct identities.
// Digest addresses the OCI image manifest. ManifestDigest addresses the
// canonical Agent manifest (the OCI config blob).
type Package struct {
	Digest         string   `json:"digest"`
	ManifestDigest string   `json:"manifestDigest"`
	Manifest       Manifest `json:"manifest"`
}

type BuildResult struct {
	Layout  string  `json:"layout"`
	Package Package `json:"package"`
}

// Build creates a deterministic OCI image layout from a local source tree.
// It never executes package files. The destination must not exist.
func Build(ctx context.Context, source, destination string) (BuildResult, error) {
	stage, dst, err := stageOutput(destination)
	if err != nil {
		return BuildResult{}, err
	}
	defer os.RemoveAll(stage)
	if err := os.MkdirAll(filepath.Join(stage, "blobs", "sha256"), 0755); err != nil {
		return BuildResult{}, err
	}
	layer, err := os.Create(filepath.Join(stage, "layer"))
	if err != nil {
		return BuildResult{}, err
	}
	h := sha256.New()
	tw := tar.NewWriter(io.MultiWriter(layer, h))
	manifest, err := scanSource(ctx, source, func(f File, data []byte) error { return writeTar(tw, f, data) })
	closeTarErr := tw.Close()
	info, statErr := layer.Stat()
	closeErr := layer.Close()
	if err := errors.Join(err, closeTarErr, statErr, closeErr); err != nil {
		return BuildResult{}, err
	}
	layerDesc := oci.Descriptor{MediaType: LayerMediaType, Digest: digest.NewDigest(digest.SHA256, h), Size: info.Size()}
	if err := os.Rename(layer.Name(), filepath.Join(stage, blobPath(layerDesc))); err != nil {
		return BuildResult{}, err
	}
	config, err := manifest.CanonicalJSON()
	if err != nil {
		return BuildResult{}, err
	}
	if len(config) > MaxManifestBytes {
		return BuildResult{}, errors.New("manifest exceeds size limit")
	}
	configDesc, err := writeBlob(stage, ConfigMediaType, config)
	if err != nil {
		return BuildResult{}, err
	}
	version := specs.Versioned{SchemaVersion: 2}
	imageManifest, err := json.Marshal(oci.Manifest{
		Versioned: version, MediaType: oci.MediaTypeImageManifest, ArtifactType: ArtifactType,
		Config: configDesc, Layers: []oci.Descriptor{layerDesc},
	})
	if err != nil {
		return BuildResult{}, err
	}
	desc, err := writeBlob(stage, oci.MediaTypeImageManifest, imageManifest)
	if err != nil {
		return BuildResult{}, err
	}
	desc.Annotations = map[string]string{oci.AnnotationRefName: LayoutTag}
	index, err := json.Marshal(oci.Index{Versioned: version, MediaType: oci.MediaTypeImageIndex, Manifests: []oci.Descriptor{desc}})
	if err != nil {
		return BuildResult{}, err
	}
	if err := os.WriteFile(filepath.Join(stage, "index.json"), index, 0644); err != nil {
		return BuildResult{}, err
	}
	if err := os.WriteFile(filepath.Join(stage, "oci-layout"), []byte(`{"imageLayoutVersion":"1.0.0"}`), 0644); err != nil {
		return BuildResult{}, err
	}
	if err := expose(ctx, stage, dst); err != nil {
		return BuildResult{}, err
	}
	return BuildResult{Layout: destination, Package: Package{desc.Digest.String(), configDesc.Digest.String(), manifest}}, nil
}

func writeTar(tw *tar.Writer, f File, data []byte) error {
	if err := tw.WriteHeader(&tar.Header{Name: f.Path, Mode: f.Mode, Size: f.Size, Typeflag: tar.TypeReg, Format: tar.FormatPAX}); err != nil {
		return err
	}
	_, err := tw.Write(data)
	return err
}

func blobPath(desc oci.Descriptor) string { return "blobs/sha256/" + desc.Digest.Encoded() }

func writeBlob(stage, mediaType string, data []byte) (oci.Descriptor, error) {
	desc := oci.Descriptor{MediaType: mediaType, Digest: digest.FromBytes(data), Size: int64(len(data))}
	return desc, os.WriteFile(filepath.Join(stage, blobPath(desc)), data, 0644)
}

func validDesc(d oci.Descriptor, mediaType string, limit int64) bool {
	return d.MediaType == mediaType && digestPattern.MatchString(d.Digest.String()) && d.Size > 0 && d.Size <= limit && len(d.URLs) == 0 && len(d.Data) == 0
}

func readBlob(root *os.File, d oci.Descriptor) ([]byte, error) {
	data, _, err := readAt(root, blobPath(d), d.Size)
	if err != nil {
		return nil, err
	}
	if int64(len(data)) != d.Size || digestBytes(data) != d.Digest.String() {
		return nil, errors.New("OCI blob checksum mismatch")
	}
	return data, nil
}

// InspectLayout fully verifies a local OCI layout produced by Build. An empty
// reference selects the package tag; a SHA-256 digest pins the package.
func InspectLayout(ctx context.Context, directory, reference string) (Package, error) {
	return readLayout(ctx, directory, reference, nil)
}

// MaterializeLayout verifies an explicitly pinned package and atomically
// exposes read-only files, directories and the canonical manifest. The
// destination must not exist. Empty source asset directories aren't stored.
func MaterializeLayout(ctx context.Context, directory, fixedDigest, destination string) (Package, error) {
	if !digestPattern.MatchString(fixedDigest) {
		return Package{}, errors.New("materialize requires a fixed sha256 digest")
	}
	stage, dst, err := stageOutput(destination)
	if err != nil {
		return Package{}, err
	}
	defer removeStage(stage)
	root, err := os.OpenRoot(stage)
	if err != nil {
		return Package{}, err
	}
	defer root.Close()
	pkg, err := readLayout(ctx, directory, fixedDigest, func(f File, data []byte) error {
		if err := root.MkdirAll(path.Dir(f.Path), 0700); err != nil {
			return err
		}
		return writeOutput(root, f.Path, data, os.FileMode(f.Mode))
	})
	if err != nil {
		return Package{}, err
	}
	data, err := pkg.Manifest.CanonicalJSON()
	if err != nil {
		return Package{}, err
	}
	if err := writeOutput(root, ManifestFile, data, 0444); err != nil {
		return Package{}, err
	}
	if err := filepath.WalkDir(stage, func(p string, entry os.DirEntry, err error) error {
		if err == nil && entry.IsDir() {
			err = os.Chmod(p, 0555)
		}
		return err
	}); err != nil {
		return Package{}, err
	}
	if err := expose(ctx, stage, dst); err != nil {
		return Package{}, err
	}
	return pkg, nil
}

func readLayout(ctx context.Context, directory, reference string, emit func(File, []byte) error) (Package, error) {
	if err := ctx.Err(); err != nil {
		return Package{}, err
	}
	if reference != "" && reference != LayoutTag && !digestPattern.MatchString(reference) {
		return Package{}, errors.New("expected package tag or a fixed sha256 digest")
	}
	root, err := openDirectory(directory)
	if err != nil {
		return Package{}, err
	}
	defer root.Close()
	header, _, err := readAt(root, "oci-layout", 1024)
	if err != nil {
		return Package{}, err
	}
	var layout oci.ImageLayout
	if json.Unmarshal(header, &layout) != nil || layout.Version != oci.ImageLayoutVersion {
		return Package{}, errors.New("invalid OCI layout version")
	}
	data, _, err := readAt(root, "index.json", MaxConfigBytes)
	if err != nil {
		return Package{}, err
	}
	var index oci.Index
	if json.Unmarshal(data, &index) != nil || index.SchemaVersion != 2 || index.MediaType != oci.MediaTypeImageIndex || len(index.Manifests) != 1 {
		return Package{}, errors.New("expected a single-package OCI index")
	}
	desc := index.Manifests[0]
	if !validDesc(desc, oci.MediaTypeImageManifest, MaxConfigBytes) || desc.Annotations[oci.AnnotationRefName] != LayoutTag || (strings.HasPrefix(reference, "sha256:") && reference != desc.Digest.String()) {
		return Package{}, errors.New("package manifest descriptor does not match the requested reference")
	}
	data, err = readBlob(root, desc)
	if err != nil {
		return Package{}, err
	}
	var image oci.Manifest
	if json.Unmarshal(data, &image) != nil || image.SchemaVersion != 2 || image.MediaType != oci.MediaTypeImageManifest || image.ArtifactType != ArtifactType || image.Subject != nil ||
		!validDesc(image.Config, ConfigMediaType, MaxManifestBytes) || len(image.Layers) != 1 || !validDesc(image.Layers[0], LayerMediaType, maxArchiveBytes) {
		return Package{}, errors.New("invalid Agent Package v2 OCI manifest")
	}
	config, err := readBlob(root, image.Config)
	if err != nil {
		return Package{}, err
	}
	var manifest Manifest
	if json.Unmarshal(config, &manifest) != nil || manifest.SchemaVersion != FormatVersion {
		return Package{}, errors.New("invalid Agent Package v2 config")
	}
	if err := validateFileList(manifest.Files); err != nil {
		return Package{}, err
	}
	computed, err := verifyLayer(ctx, root, image.Layers[0], manifest.Files, emit)
	if err != nil {
		return Package{}, err
	}
	canonical, err := computed.CanonicalJSON()
	if err != nil || !bytes.Equal(canonical, config) {
		return Package{}, errors.New("OCI config does not match verified package contents")
	}
	return Package{desc.Digest.String(), image.Config.Digest.String(), computed}, nil
}

func validateFileList(files []File) error {
	if len(files) < 2 || len(files) > MaxFiles {
		return errors.New("invalid package file count")
	}
	var total int64
	var prev string
	idx := newIndex()
	for _, f := range files {
		if f.Path <= prev || (f.Mode != 0444 && f.Mode != 0555) || f.Size < 0 || f.Size > fileLimit(f.Path) || !digestPattern.MatchString(f.Digest) {
			return errors.New("invalid or unsorted package file metadata")
		}
		if err := idx.add(f.Path); err != nil {
			return err
		}
		total += f.Size
		if total > MaxPackageBytes {
			return errors.New("package exceeds total size limit")
		}
		prev = f.Path
	}
	return idx.finish()
}

func verifyLayer(ctx context.Context, root *os.File, desc oci.Descriptor, files []File, emit func(File, []byte) error) (Manifest, error) {
	archive, err := openRelative(root, blobPath(desc))
	if err != nil {
		return Manifest{}, err
	}
	defer archive.Close()
	actual := sha256.New()
	reader := io.TeeReader(io.LimitReader(archive, desc.Size+1), actual)
	tr := tar.NewReader(reader)
	// Compare the complete archive to the canonical serialization as well as
	// its descriptor. This also rejects hidden PAX records and trailing bytes.
	canonical := sha256.New()
	tw := tar.NewWriter(canonical)
	c := newCollector()
	invalid := errors.New("invalid package archive entry")
	for _, f := range files {
		if err := ctx.Err(); err != nil {
			return Manifest{}, err
		}
		h, err := tr.Next()
		if err != nil || h.Name != f.Path || h.Typeflag != tar.TypeReg || h.Linkname != "" || h.Size != f.Size || h.Mode != f.Mode {
			return Manifest{}, invalid
		}
		data := make([]byte, int(f.Size))
		if _, err := io.ReadFull(tr, data); err != nil || digestBytes(data) != f.Digest {
			return Manifest{}, errors.New("package file checksum mismatch")
		}
		if err := c.add(f, data); err != nil {
			return Manifest{}, err
		}
		if err := writeTar(tw, f, data); err != nil {
			return Manifest{}, err
		}
		if emit != nil {
			if err := emit(f, data); err != nil {
				return Manifest{}, err
			}
		}
	}
	if _, err := tr.Next(); err != io.EOF {
		return Manifest{}, invalid
	}
	if n, err := io.Copy(io.Discard, reader); err != nil || n != 0 {
		return Manifest{}, errors.New("unexpected trailing package archive content")
	}
	info, err := archive.Stat()
	if err != nil || info.Size() != desc.Size || tw.Close() != nil || !bytes.Equal(actual.Sum(nil), canonical.Sum(nil)) || digest.NewDigest(digest.SHA256, actual) != desc.Digest {
		return Manifest{}, errors.New("package archive checksum or canonical encoding mismatch")
	}
	if err := ctx.Err(); err != nil {
		return Manifest{}, err
	}
	return c.finish()
}

func writeOutput(root *os.Root, path string, data []byte, mode os.FileMode) error {
	f, err := root.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	_, err = f.Write(data)
	return errors.Join(err, f.Chmod(mode), f.Close())
}

func stageOutput(destination string) (stage, dst string, err error) {
	if destination == "" {
		return "", "", errors.New("destination is required")
	}
	destination, err = filepath.Abs(destination)
	if err != nil {
		return "", "", err
	}
	if _, err := os.Lstat(destination); !errors.Is(err, os.ErrNotExist) {
		if err == nil {
			err = &os.PathError{Op: "create output directory", Path: destination, Err: os.ErrExist}
		}
		return "", "", err
	}
	stage, err = os.MkdirTemp(filepath.Dir(destination), ".a8s-package-*")
	return stage, destination, err
}

func removeStage(stage string) {
	// Restore write permission only to private staging directories if exposure
	// failed, never to the final destination.
	_ = filepath.WalkDir(stage, func(path string, entry os.DirEntry, err error) error {
		if err == nil && entry.IsDir() {
			_ = os.Chmod(path, 0700)
		}
		return nil
	})
	_ = os.RemoveAll(stage)
}

func expose(ctx context.Context, stage, destination string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return renameNoReplace(stage, destination)
}
