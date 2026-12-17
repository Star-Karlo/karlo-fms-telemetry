package dashcam

import (
	"encoding/json"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
)

// The settings catalog lists, per camera model, the settings Karlo offers to
// change, under stable Karlo keys (dms.smoking.interval_s) rather than the
// camera's own names (DMS smoke_alarm.delay). Master data stores profiles by
// these keys; another model or vendor maps the same key to its own field.
//
// Sources for MC30-01, read 2026-12-11:
//   - the camera's own settings reads (field names and current values);
//   - VSS web's parameter pages on our VSS box (js/parameter/MDVR_web.js,
//     aibox.js, js/js/parameter/paramConvert.js) for labels, options and the
//     min/max VSS web enforces;
//   - Howen "DashCam MC30-01H AI User Manual" V1.0R2 for meanings and units.
//
// Where no source gives a range, the range is Karlo's choice (Note says so).
// An entry that is not Confirmed has a meaning or unit no source pins down: it
// is read but never written, until a test on a camera confirms it.

// Setting types.
const (
	TypeBool  = "bool"  // camera "1"/"0"; API true/false
	TypeInt   = "int"   // camera text; API whole number
	TypeFloat = "float" // camera text; API number
	TypeEnum  = "enum"  // camera text; API one of Options
)

// Who may change a setting is decided by master data; Level only labels it.
const (
	LevelBasic    = "basic"    // client admins and fleet managers
	LevelAdvanced = "advanced" // Karlo staff
)

// CatalogOption is one choice of an enum setting.
type CatalogOption struct {
	Value   int    `json:"value"`
	LabelEN string `json:"label_en"`
	LabelID string `json:"label_id"`
}

// CatalogEntry is one setting Karlo offers.
type CatalogEntry struct {
	Key     string          `json:"key" example:"dms.smoking.interval_s"`
	Group   string          `json:"group" example:"dms.smoking"`
	LabelEN string          `json:"label_en" example:"Smoking: interval between alerts"`
	LabelID string          `json:"label_id" example:"Merokok: jeda antar alert"`
	Type    string          `json:"type" example:"int"`
	Unit    string          `json:"unit,omitempty" example:"s"`
	Min     *float64        `json:"min,omitempty"`
	Max     *float64        `json:"max,omitempty"`
	Options []CatalogOption `json:"options,omitempty"`
	Level   string          `json:"level" example:"basic"`
	// Confirmed: meaning and unit are known; false = read-only.
	Confirmed bool   `json:"confirmed"`
	Note      string `json:"note,omitempty"`
	// Where the camera keeps it: segment, and the field path inside it.
	Segment string `json:"segment" example:"DMS"`
	Path    string `json:"path" example:"smoke_alarm.delay"`
}

// Catalog is the settings catalog of one camera model.
type Catalog struct {
	Model string `json:"model" example:"MC30-01"`
	// Aliases: other device types VSS reports for the same hardware.
	Aliases []string       `json:"aliases,omitempty"`
	Entries []CatalogEntry `json:"entries"`
	byKey   map[string]*CatalogEntry
}

// Entry returns the entry for a key.
func (c *Catalog) Entry(key string) (*CatalogEntry, bool) {
	e, ok := c.byKey[key]
	return e, ok
}

// segments lists the segments the given entries live in, sorted.
func segmentsOf(entries []*CatalogEntry) []string {
	seen := map[string]bool{}
	var out []string
	for _, e := range entries {
		if !seen[e.Segment] {
			seen[e.Segment] = true
			out = append(out, e.Segment)
		}
	}
	sort.Strings(out)
	return out
}

// catalogs holds every model's catalog, by model and alias, upper case.
var catalogs = map[string]*Catalog{}

func register(c *Catalog) {
	c.byKey = make(map[string]*CatalogEntry, len(c.Entries))
	for i := range c.Entries {
		e := &c.Entries[i]
		if _, dup := c.byKey[e.Key]; dup {
			panic("dashcam catalog " + c.Model + ": duplicate key " + e.Key)
		}
		if neverWritable[strings.ToUpper(e.Segment)] {
			panic("dashcam catalog " + c.Model + ": " + e.Key + " is in never-writable segment " + e.Segment)
		}
		c.byKey[e.Key] = e
	}
	for _, m := range append([]string{c.Model}, c.Aliases...) {
		catalogs[strings.ToUpper(strings.TrimSpace(m))] = c
	}
}

// CatalogFor returns the catalog for a device type as VSS reports it.
func CatalogFor(model string) (*Catalog, bool) {
	c, ok := catalogs[strings.ToUpper(strings.TrimSpace(model))]
	return c, ok
}

// EntryAt returns the setting kept at path in segment, in any model's catalog.
// For the command log, whose rows do not say the camera's model.
func EntryAt(segment, path string) (*CatalogEntry, bool) {
	for _, m := range CatalogModels() {
		c, _ := CatalogFor(m)
		for i := range c.Entries {
			if e := &c.Entries[i]; e.Segment == segment && e.Path == path {
				return e, true
			}
		}
	}
	return nil, false
}

// Value turns what the camera reported into the API's value, or leaves it as it
// is when the catalog cannot read it.
func (e *CatalogEntry) Value(raw any) any {
	if v, err := e.fromCamera(raw); err == nil {
		return v
	}
	return raw
}

// CatalogModels lists the models with a catalog, aliases left out.
func CatalogModels() []string {
	seen := map[*Catalog]bool{}
	var out []string
	for _, c := range catalogs {
		if !seen[c] {
			seen[c] = true
			out = append(out, c.Model)
		}
	}
	sort.Strings(out)
	return out
}

// toCamera checks a value against the entry and returns it as the camera
// keeps it (text).
func (e *CatalogEntry) toCamera(v any) (string, error) {
	switch e.Type {
	case TypeBool:
		b, ok := v.(bool)
		if !ok {
			return "", fmt.Errorf("%s takes true or false", e.Key)
		}
		if b {
			return "1", nil
		}
		return "0", nil
	case TypeInt, TypeFloat, TypeEnum:
		f, ok := number(v)
		if !ok {
			return "", fmt.Errorf("%s takes a number", e.Key)
		}
		if e.Type != TypeFloat && f != math.Trunc(f) {
			return "", fmt.Errorf("%s takes a whole number", e.Key)
		}
		if e.Type == TypeEnum {
			for _, o := range e.Options {
				if float64(o.Value) == f {
					return strconv.Itoa(o.Value), nil
				}
			}
			return "", fmt.Errorf("%s must be one of %s", e.Key, e.optionList())
		}
		if (e.Min != nil && f < *e.Min) || (e.Max != nil && f > *e.Max) {
			return "", fmt.Errorf("%s must be between %s and %s %s", e.Key, fmtNum(e.Min), fmtNum(e.Max), e.Unit)
		}
		return strconv.FormatFloat(f, 'f', -1, 64), nil
	}
	return "", fmt.Errorf("%s has unknown type %q", e.Key, e.Type)
}

// fromCamera turns the camera's text into the API's value.
func (e *CatalogEntry) fromCamera(raw any) (any, error) {
	s, ok := raw.(string)
	if !ok {
		return nil, fmt.Errorf("%s: the camera reported %v, not text", e.Key, raw)
	}
	switch e.Type {
	case TypeBool:
		switch strings.TrimSpace(s) {
		case "1":
			return true, nil
		case "0":
			return false, nil
		}
		return nil, fmt.Errorf("%s: the camera reported %q, not 0/1", e.Key, s)
	case TypeInt, TypeEnum:
		n, err := strconv.ParseInt(strings.TrimSpace(s), 10, 64)
		if err != nil {
			return nil, fmt.Errorf("%s: the camera reported %q, not a whole number", e.Key, s)
		}
		return n, nil
	case TypeFloat:
		f, err := strconv.ParseFloat(strings.TrimSpace(s), 64)
		if err != nil {
			return nil, fmt.Errorf("%s: the camera reported %q, not a number", e.Key, s)
		}
		return f, nil
	}
	return nil, fmt.Errorf("%s has unknown type %q", e.Key, e.Type)
}

func (e *CatalogEntry) optionList() string {
	parts := make([]string, len(e.Options))
	for i, o := range e.Options {
		parts[i] = fmt.Sprintf("%d (%s)", o.Value, o.LabelEN)
	}
	return strings.Join(parts, ", ")
}

func number(v any) (float64, bool) {
	switch n := v.(type) {
	case float64:
		return n, true
	case json.Number:
		f, err := n.Float64()
		return f, err == nil
	case int:
		return float64(n), true
	case int64:
		return float64(n), true
	}
	return 0, false
}

func fmtNum(f *float64) string {
	if f == nil {
		return "any"
	}
	return strconv.FormatFloat(*f, 'f', -1, 64)
}

// lookupPath finds a field in a segment as the camera reported it.
func lookupPath(seg map[string]any, path string) (any, bool) {
	var cur any = seg
	for _, part := range strings.Split(path, ".") {
		m, ok := cur.(map[string]any)
		if !ok {
			return nil, false
		}
		if cur, ok = m[part]; !ok {
			return nil, false
		}
	}
	return cur, true
}

// setPath places a value at a dotted path, making the groups on the way.
func setPath(seg map[string]any, path string, v any) {
	parts := strings.Split(path, ".")
	for _, p := range parts[:len(parts)-1] {
		next, ok := seg[p].(map[string]any)
		if !ok {
			next = map[string]any{}
			seg[p] = next
		}
		seg = next
	}
	seg[parts[len(parts)-1]] = v
}

// changesFor checks values by Karlo key and turns them into the camera's
// segment -> group -> field changes. Every key must be in the catalog and
// confirmed, and every value must fit its entry.
func (c *Catalog) changesFor(values map[string]any) (map[string]map[string]any, error) {
	if len(values) == 0 {
		return nil, fmt.Errorf("values is required: {\"%s\": 300}", c.Entries[0].Key)
	}
	out := map[string]map[string]any{}
	for key, v := range values {
		e, ok := c.Entry(key)
		if !ok {
			return nil, fmt.Errorf("%w: %q is not in the %s settings catalog", errNotWritable, key, c.Model)
		}
		if !e.Confirmed {
			return nil, fmt.Errorf("%w: %s is read-only until its meaning is confirmed on a camera (%s)", errNotWritable, key, e.Note)
		}
		cam, err := e.toCamera(v)
		if err != nil {
			return nil, err
		}
		if out[e.Segment] == nil {
			out[e.Segment] = map[string]any{}
		}
		setPath(out[e.Segment], e.Path, cam)
	}
	return out, nil
}

// valuesFrom reads entries' values out of segments as the camera reported
// them. Entries the camera did not report, or reported in a form that does
// not fit, are listed in missing rather than guessed.
func valuesFrom(entries []*CatalogEntry, segs map[string]json.RawMessage) (map[string]any, map[string]string) {
	parsed := map[string]map[string]any{}
	for name, raw := range segs {
		m := map[string]any{}
		if json.Unmarshal(raw, &m) == nil {
			parsed[name] = m
		}
	}
	values, missing := map[string]any{}, map[string]string{}
	for _, e := range entries {
		raw, ok := lookupPath(parsed[e.Segment], e.Path)
		if !ok {
			missing[e.Key] = "the camera did not report " + e.Segment + " " + e.Path
			continue
		}
		v, err := e.fromCamera(raw)
		if err != nil {
			missing[e.Key] = err.Error()
			continue
		}
		values[e.Key] = v
	}
	return values, missing
}
