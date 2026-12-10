// Copyright 2026 The HuaTuo Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package formatter

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
)

// StagedFile accepts streaming output in the target directory and exposes it
// under the final name only after Commit succeeds. The caller must Close it.
type StagedFile struct {
	file        *os.File
	tempPath    string
	path        string
	isDirectory bool
}

func (d *LocalDestination) StageFile(extension string) (*StagedFile, error) {
	if d.isStdout || d.file != nil {
		return nil, fmt.Errorf("atomic profiling output requires an unopened file destination")
	}
	path := d.path
	dir := filepath.Dir(path)
	if d.isDirectory {
		dir = path
	}
	file, err := os.CreateTemp(dir, ".profile_*"+extension)
	if err != nil {
		return nil, fmt.Errorf("create temporary profiling output in %q: %w", dir, err)
	}
	if d.isDirectory {
		path = filepath.Join(dir, strings.TrimPrefix(filepath.Base(file.Name()), "."))
	}
	return &StagedFile{file: file, tempPath: file.Name(), path: path, isDirectory: d.isDirectory}, nil
}

func (f *StagedFile) Write(data []byte) (int, error) {
	if f.file == nil {
		return 0, io.ErrClosedPipe
	}
	return f.file.Write(data)
}

func (f *StagedFile) Commit(ctx context.Context) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if f.file == nil {
		return "", io.ErrClosedPipe
	}
	err := f.file.Close()
	f.file = nil
	if err != nil {
		return "", fmt.Errorf("close profiling output: %w", err)
	}
	if err := checkAtomicTarget(f.tempPath, f.path, f.isDirectory); err != nil {
		return "", err
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	return f.publish()
}

func (f *StagedFile) publish() (string, error) {
	var err error
	if f.isDirectory {
		err = os.Link(f.tempPath, f.path)
	} else {
		err = os.Rename(f.tempPath, f.path)
	}
	if err != nil {
		return "", fmt.Errorf("publish profiling output %q: %w", f.path, err)
	}
	return f.path, nil
}

func (f *StagedFile) Close() error {
	var closeErr error
	if f.file != nil {
		closeErr = f.file.Close()
		f.file = nil
	}
	removeErr := os.Remove(f.tempPath)
	if errors.Is(removeErr, os.ErrNotExist) {
		removeErr = nil
	}
	return errors.Join(closeErr, removeErr)
}
