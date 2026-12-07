package clusteragent

import (
	"errors"
	"os"
)

var removeRuntimePath = os.Remove
var removeRuntimeTree = os.RemoveAll
var chmodRuntimePath = os.Chmod

func removeRuntimeFile(path string) error {
	err := removeRuntimePath(path)
	if os.IsNotExist(err) {
		return nil
	}
	return runtimeError("remove "+path, err)
}

func joinIOErrors(primary, cleanup error) error {
	if cleanup == nil {
		return primary
	}
	if primary == nil {
		return cleanup
	}
	return errors.Join(primary, cleanup)
}
