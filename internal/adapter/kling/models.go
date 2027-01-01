package kling

import (
	"errors"
	"fmt"
	"net/url"
	"slices"
	"strconv"
	"strings"

	"github.com/google/uuid"

	"github.com/HuangYuChuh/difflo/internal/adapter"
	"github.com/HuangYuChuh/difflo/internal/domain"
)

const (
	PreviewModel = domain.KlingPreviewModel
	finalTool    = "draft_to_final_video"
)

type ModelCatalog map[string]struct {
	Default string      `json:"defaultModel"`
	Models  []ModelSpec `json:"models"`
}

type ModelSpec struct {
	Name      string       `json:"model"`
	Arguments []ModelField `json:"arguments"`
	Inputs    []ModelField `json:"inputs"`
}

type ModelField struct {
	Name     string   `json:"name"`
	Required bool     `json:"required"`
	Types    []string `json:"allowedInputTypes,omitempty"`
}

type ToolPlan struct {
	Tool      string
	Model     string
	arguments []map[string]string
	inputs    []referenceSlot
}

type referenceSlot struct {
	name string
	id   string
}

var generationKinds = map[string]domain.MediaKind{
	"text_to_image":  domain.MediaImage,
	"image_to_image": domain.MediaImage,
	"text_to_video":  domain.MediaVideo,
	"text_to_audio":  domain.MediaAudio,
	"image_to_video": domain.MediaVideo,
	"motion_control": domain.MediaVideo,
	"omni_ref_video": domain.MediaVideo,
}

func outputKind(tool string) domain.MediaKind {
	if tool == finalTool {
		return domain.MediaVideo
	}
	if tool == ToolAudioEdit {
		return domain.MediaAudio
	}
	return generationKinds[tool]
}

// PlanTool 在上传素材前按账号的实时模型参数和素材槽位校验任务。
func (c ModelCatalog) PlanTool(tool string, spec domain.JobSpec, refs map[string]domain.MediaKind) (ToolPlan, error) {
	kind, ok := generationKinds[tool]
	if !ok {
		return ToolPlan{}, errors.New("kling: unsupported generation tool")
	}
	if spec.Kind != kind || spec.DurationSec < 0 {
		return ToolPlan{}, errors.New("kling: incompatible media kind or duration")
	}
	def := c[tool]
	name := strings.TrimSpace(spec.Model)
	if name == "" {
		name = def.Default
	}
	idx := slices.IndexFunc(def.Models, func(m ModelSpec) bool { return name != "" && m.Name == name })
	if idx < 0 {
		return ToolPlan{}, fmt.Errorf("%w: kling model unavailable for %s", adapter.ErrCandidateIneligible, tool)
	}
	model := def.Models[idx]
	if kind == domain.MediaAudio {
		if err := spec.ValidateAudio(); err != nil {
			return ToolPlan{}, err
		}
		mode := spec.Extra["mode"]
		if mode == "" {
			mode = "fast"
		}
		spec.Extra = map[string]string{"mode": mode, "count": "1"}
	}
	args, err := model.bindArguments(spec)
	if err != nil {
		return ToolPlan{}, err
	}
	inputs, err := model.bindInputs(spec.ReferenceIDs, refs)
	if err != nil {
		return ToolPlan{}, err
	}
	if kind != domain.MediaAudio && len(model.Inputs) != 0 && len(inputs) == 0 {
		return ToolPlan{}, errors.New("kling: reference media required")
	}
	return ToolPlan{Tool: tool, Model: name, arguments: args, inputs: inputs}, nil
}

func (m ModelSpec) bindArguments(spec domain.JobSpec) ([]map[string]string, error) {
	values := map[string]string{"prompt": spec.Prompt}
	if spec.AspectRatio != "" {
		values["aspect_ratio"] = spec.AspectRatio
	}
	if spec.DurationSec > 0 {
		values["duration"] = strconv.Itoa(spec.DurationSec)
	}
	if spec.Resolution != "" {
		if spec.Kind == domain.MediaImage {
			values["img_resolution"] = spec.Resolution
		} else {
			values["resolution"] = spec.Resolution
		}
	}
	for name, value := range spec.Extra {
		switch name {
		case "prompt", "aspect_ratio", "duration", "img_resolution", "resolution":
			return nil, errors.New("kling: extra cannot override a standard argument")
		}
		values[name] = value
	}
	args := make([]map[string]string, 0, len(values))
	for _, field := range m.Arguments {
		v, given := values[field.Name]
		if !field.Required && !given {
			continue
		}
		if strings.TrimSpace(v) == "" {
			return nil, fmt.Errorf("kling: missing argument %s", field.Name)
		}
		args = append(args, map[string]string{"name": field.Name, "value": v})
		delete(values, field.Name)
	}
	if len(values) > 0 {
		return nil, errors.New("kling: unsupported argument for selected model")
	}
	return args, nil
}

func slotKind(name string) domain.MediaKind {
	switch {
	case name == "video", strings.HasPrefix(name, "video_"):
		return domain.MediaVideo
	case name == "image", name == "first_image", name == "tail_image", name == "scene_image", name == "style_image",
		strings.HasPrefix(name, "image_"), strings.HasPrefix(name, "subject_image_"), strings.HasPrefix(name, "keyframe_"):
		return domain.MediaImage
	default:
		return ""
	}
}

func (m ModelSpec) bindInputs(ids []string, refs map[string]domain.MediaKind) ([]referenceSlot, error) {
	pending := map[domain.MediaKind][]string{}
	for _, id := range ids {
		kind := refs[id]
		if strings.TrimSpace(id) == "" || (kind != domain.MediaImage && kind != domain.MediaVideo) {
			return nil, errors.New("kling: missing reference or unsupported media type")
		}
		pending[kind] = append(pending[kind], id)
	}
	var bound []referenceSlot
	for _, field := range m.Inputs {
		kind := slotKind(field.Name)
		if len(pending[kind]) == 0 || !slices.Contains(field.Types, "URL") {
			if field.Required {
				return nil, fmt.Errorf("kling: missing input %s", field.Name)
			}
			continue
		}
		bound = append(bound, referenceSlot{name: field.Name, id: pending[kind][0]})
		pending[kind] = pending[kind][1:]
	}
	if len(bound) != len(ids) {
		return nil, errors.New("kling: incompatible or excess references")
	}
	return bound, nil
}

// Envelope 只组装参数。上传地址必须由区域上传器核验，调用方不能传入任意外部地址。
func (p ToolPlan) Envelope(trace uuid.UUID, uploaded map[string]string) (map[string]any, error) {
	if trace.Version() != 7 || trace.Variant() != uuid.RFC4122 || p.Model == "" || len(p.arguments) == 0 {
		return nil, errors.New("kling: invalid task trace or tool plan")
	}
	payload := map[string]any{"model": p.Model, "arguments": p.arguments, "taskTraceId": trace.String()}
	if len(p.inputs) > 0 {
		inputs := make([]map[string]string, 0, len(p.inputs))
		for _, slot := range p.inputs {
			raw := uploaded[slot.id]
			u, err := url.Parse(raw)
			if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.Fragment != "" {
				return nil, fmt.Errorf("kling: missing or invalid media for %s", slot.name)
			}
			inputs = append(inputs, map[string]string{"name": slot.name, "inputType": "URL", "url": raw})
		}
		payload["inputs"] = inputs
	}
	return payload, nil
}
