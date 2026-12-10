package cmd

import (
	"testing"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/assert"
)

func TestIsGeneratedCommand(t *testing.T) {
	root := &cobra.Command{Use: BinaryName}
	help := &cobra.Command{Use: "help"}
	// cobra adds this hidden command itself when it executes. It is built here the same way.
	complete := &cobra.Command{Use: cobra.ShellCompRequestCmd + " [command-line]", Aliases: []string{cobra.ShellCompNoDescRequestCmd}}
	completion := &cobra.Command{Use: "completion"}
	bash := &cobra.Command{Use: "bash"}
	entry := &cobra.Command{Use: "entry"}
	entryHelp := &cobra.Command{Use: "help"}
	entryInfo := &cobra.Command{Use: "info"}
	root.AddCommand(help, complete, completion, entry)
	completion.AddCommand(bash)
	entry.AddCommand(entryHelp, entryInfo)

	for _, c := range []*cobra.Command{help, complete, bash} {
		assert.True(t, isGeneratedCommand(c), c.CommandPath())
	}
	for _, c := range []*cobra.Command{root, completion, entry, entryHelp, entryInfo} {
		assert.False(t, isGeneratedCommand(c), c.CommandPath())
	}
}
