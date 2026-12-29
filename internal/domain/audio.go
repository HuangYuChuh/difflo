package domain

import (
	"errors"
	"strings"
)

// ValidateAudio 只接受单条文生音频，不上传素材。
func (s JobSpec) ValidateAudio() error {
	if s.Kind != MediaAudio {
		return nil
	}
	if strings.TrimSpace(s.Prompt) == "" || strings.TrimSpace(s.Model) == "" {
		return errors.New("text-to-audio requires a model and prompt")
	}
	if s.Resolution != "" || s.AspectRatio != "" || s.DurationSec != 0 || len(s.ReferenceIDs) != 0 || s.AllowRelax {
		return errors.New("text-to-audio does not accept video settings, references or relax mode")
	}
	for key, value := range s.Extra {
		if key == "mode" && (value == "fast" || value == "pro") ||
			key == "count" && value == "1" || key == "kling_tool" && value == "text_to_audio" {
			continue
		}
		return errors.New("text-to-audio only accepts mode fast or pro and count 1")
	}
	return nil
}
