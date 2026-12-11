package schemainit

import "golang.org/x/sys/windows"

func publishSQLiteFile(stage, path string) error {
	from, err := windows.UTF16PtrFromString(stage)
	if err != nil {
		return err
	}
	to, err := windows.UTF16PtrFromString(path)
	if err != nil {
		return err
	}
	// Omit MOVEFILE_REPLACE_EXISTING: publication must never replace a target.
	return windows.MoveFileEx(from, to, windows.MOVEFILE_WRITE_THROUGH)
}
