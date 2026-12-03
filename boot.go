package main

import (
	"errors"
	"fmt"
)

// kernelBootBytes bounds a stored kernel boot identity.
const kernelBootBytes = 64

// validKernelBoot checks the identity kernelBoot read for the current kernel
// boot session. Every process of an earlier session is gone, so state stamped
// with another boot cannot describe a live guardian, child or process group.
func validKernelBoot(boot string, err error) (string, error) {
	if err != nil {
		return "", fmt.Errorf("read kernel boot identity: %w", err)
	}
	if boot == "" || len(boot) > kernelBootBytes {
		return "", errors.New("invalid kernel boot identity")
	}
	return boot, nil
}
