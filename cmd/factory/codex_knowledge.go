package main

import (
	"errors"

	"github.com/kingpinXD/factory/internal/codex"
)

func codexBrainRead(brain, path string, maxBytes int) (string, error) {
	text, err := readBrainKnowledge(brain, path, maxBytes)
	if err == nil {
		return text, nil
	}
	if maxBytes < 1 || maxBytes > brainReadLimit {
		return "", &codex.ToolInputError{Message: "brain_read max_bytes must be between 1 and 65536"}
	}
	var budget *fileReadBudgetError
	if errors.As(err, &budget) {
		if maxBytes < brainReadLimit && budget.Size <= brainReadLimit {
			return "", &codex.ToolInputError{Message: "knowledge file exceeds requested max_bytes; omit max_bytes or use 65536 to retry; no content was returned"}
		}
		return "", &codex.ToolInputError{Message: "knowledge file exceeds the 65536 byte limit; use a smaller knowledge file; no content was returned"}
	}
	var missing *knowledgeReadMissing
	if errors.As(err, &missing) {
		return "", &codex.ToolInputError{Message: "knowledge file does not exist in this brain; if it is optional, report its absence and continue with available knowledge"}
	}
	var refusal *knowledgeReadRefusal
	if errors.As(err, &refusal) {
		return "", &codex.ToolInputError{Message: "knowledge path must name an allowed regular markdown file without symlinks; correct the path; no content was returned"}
	}
	return "", codex.HelperToolFailure("brain_read_io", err)
}
