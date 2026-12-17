package main

import (
	_ "embed"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
)

//go:embed report.html
var page string

// The scan scratch directory and report directory may be on different volumes.
func publishPrefixes(path, source string) error {
	in, err := os.Open(source)
	if err != nil {
		return err
	}
	defer in.Close()
	return publishFile(path, func(f *os.File) error {
		_, err := io.Copy(f, in)
		return err
	})
}

// JSON's default HTML escaping keeps untrusted labels inside the data block.
// Publish only a completely written report.
func writeReport(path string, r *report) error {
	before, after, ok := strings.Cut(page, "<!--INVENTORY_DATA-->")
	if !ok {
		return errors.New("报告模板缺少数据占位符")
	}
	return publishFile(path, func(f *os.File) error {
		if _, err := f.WriteString(before); err != nil {
			return err
		}
		if err := json.NewEncoder(f).Encode(r); err != nil {
			return err
		}
		_, err := f.WriteString(after)
		return err
	})
}

func publishFile(path string, write func(*os.File) error) error {
	f, err := os.CreateTemp(filepath.Dir(path), ".inventory-*.tmp")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	err = write(f)
	closeErr := f.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	return os.Rename(f.Name(), path)
}
