package main

import (
	"os"
	"strings"
)

func kernelBoot() (string, error) {
	data, err := os.ReadFile("/proc/sys/kernel/random/boot_id")
	return validKernelBoot(strings.TrimSpace(string(data)), err)
}
