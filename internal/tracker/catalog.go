// Package tracker changes settings on the Teltonika GPS trackers.
//
// FMS asks by Karlo key ("report.moving_interval_s": 60). The request waits in
// a queue until the GPS server (GPS-NEW, the one trackers connect to) collects
// it, sends it to the tracker and posts the tracker's answer back. This
// service decides every command; the GPS server only carries them.
package tracker

import (
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
)

// Setting types.
const (
	TypeBool = "bool" // tracker "1"/"0"; API true/false
	TypeInt  = "int"  // API whole number
)

// Who may change a setting is decided by master data; Level only labels it.
const (
	LevelBasic    = "basic"    // client admins and fleet managers
	LevelAdvanced = "advanced" // Karlo staff
)

// CatalogEntry is one setting Karlo offers.
type CatalogEntry struct {
	Key     string `json:"key" example:"report.moving_interval_s"`
	Group   string `json:"group" example:"report"`
	LabelEN string `json:"label_en" example:"Record interval while moving"`
	LabelID string `json:"label_id" example:"Jeda rekam saat berjalan"`
	Type    string `json:"type" example:"int"`
	Unit    string `json:"unit,omitempty" example:"s"`
	Min     *int   `json:"min,omitempty" example:"10"`
	Max     *int   `json:"max,omitempty" example:"300"`
	Level   string `json:"level" example:"advanced"`
	// Confirmed: seen working on a real tracker of this model; false = read-only.
	Confirmed bool   `json:"confirmed"`
	Note      string `json:"note,omitempty"`
	// Parameters are the Teltonika parameter IDs. All get the same value: the
	// tracker keeps one per network (home, roaming, unknown), and our SIMs roam.
	Parameters []int `json:"parameters" example:"10050,10150,10250"`
}

// Catalog is the settings catalog of one tracker model.
type Catalog struct {
	Model   string         `json:"model" example:"FMX920"`
	Aliases []string       `json:"aliases,omitempty" example:"FMB920,FMC920"`
	Entries []CatalogEntry `json:"entries"`
}

func ptr(n int) *int { return &n }

func parkedInterval(confirmed bool) CatalogEntry {
	return CatalogEntry{Key: "report.parked_interval_s", Group: "report",
		LabelEN: "Record interval while parked", LabelID: "Jeda rekam saat parkir",
		Type: TypeInt, Unit: "s", Min: ptr(30), Max: ptr(3600), Level: LevelAdvanced, Confirmed: confirmed,
		Note:       "The range is Karlo's choice; the tracker takes 0 to 2592000. Longer than the SOP's offline limit raises false offline alerts.",
		Parameters: []int{10000, 10100, 10200}}
}

func movingInterval(confirmed bool) CatalogEntry {
	return CatalogEntry{Key: "report.moving_interval_s", Group: "report",
		LabelEN: "Record interval while moving", LabelID: "Jeda rekam saat berjalan",
		Type: TypeInt, Unit: "s", Min: ptr(10), Max: ptr(300), Level: LevelAdvanced, Confirmed: confirmed,
		Note:       "The range is Karlo's choice; the tracker takes 0 to 2592000. Shorter uses more SIM data.",
		Parameters: []int{10050, 10150, 10250}}
}

// catalogs lists every model. Adding a model or a setting is an entry here.
var catalogs = []*Catalog{
	{Model: "FMX920", Aliases: []string{"FMB920", "FMC920"}, Entries: []CatalogEntry{
		parkedInterval(true), movingInterval(true),
	}},
	{Model: "FMB150", Entries: []CatalogEntry{
		parkedInterval(true), movingInterval(true),
		{Key: "can.fuel_consumed", Group: "can",
			LabelEN: "Send fuel consumed (CAN)", LabelID: "Kirim data BBM terpakai (CAN)",
			Type: TypeBool, Level: LevelAdvanced, Confirmed: true,
			Note:       "Only trucks whose CAN bus reports it will send a value.",
			Parameters: []int{45120}},
	}},
	// No FMB003 has been tried yet, so its settings are read-only.
	{Model: "FMB003", Entries: []CatalogEntry{
		parkedInterval(false), movingInterval(false),
	}},
}

// neverWritable: a wrong value cuts the tracker off from our server (2000-2999:
// APN, server address) or from FOTA WEB (13000-13999), and takes a visit to the
// truck to undo.
func neverWritable(id int) bool { return id/1000 == 2 || id/1000 == 13 }

func init() {
	for _, c := range catalogs {
		seen := map[string]bool{}
		for _, e := range c.Entries {
			if seen[e.Key] || len(e.Parameters) == 0 {
				panic("tracker catalog " + c.Model + ": " + e.Key + " is listed twice or has no parameters")
			}
			seen[e.Key] = true
			for _, id := range e.Parameters {
				if neverWritable(id) {
					panic(fmt.Sprintf("tracker catalog %s: %s uses parameter %d, which is never written", c.Model, e.Key, id))
				}
			}
		}
	}
}

// CatalogFor returns the catalog for a model name or alias.
func CatalogFor(model string) (*Catalog, bool) {
	model = strings.TrimSpace(model)
	for _, c := range catalogs {
		for _, m := range append([]string{c.Model}, c.Aliases...) {
			if strings.EqualFold(m, model) {
				return c, true
			}
		}
	}
	return nil, false
}

// CatalogModels lists the models with a catalog, aliases left out.
func CatalogModels() []string {
	out := make([]string, len(catalogs))
	for i, c := range catalogs {
		out[i] = c.Model
	}
	return out
}

func (c *Catalog) entry(key string) (*CatalogEntry, bool) {
	for i := range c.Entries {
		if c.Entries[i].Key == key {
			return &c.Entries[i], true
		}
	}
	return nil, false
}

// parameters lists every parameter ID in the catalog.
func (c *Catalog) parameters() []int {
	var out []int
	for _, e := range c.Entries {
		out = append(out, e.Parameters...)
	}
	sort.Ints(out)
	return out
}

// toTracker turns {Karlo key: value} into {parameter ID: value}, checking every
// value against the catalog.
func (c *Catalog) toTracker(values map[string]any) (map[int]int, error) {
	out := map[int]int{}
	for key, v := range values {
		e, ok := c.entry(key)
		if !ok {
			return nil, fmt.Errorf("%s has no setting %s", c.Model, key)
		}
		if !e.Confirmed {
			return nil, fmt.Errorf("%s is read-only on %s: not yet tried on a real tracker", key, c.Model)
		}
		n, err := e.number(v)
		if err != nil {
			return nil, err
		}
		for _, id := range e.Parameters {
			out[id] = n
		}
	}
	return out, nil
}

func (e *CatalogEntry) number(v any) (int, error) {
	if e.Type == TypeBool {
		b, ok := v.(bool)
		if !ok {
			return 0, fmt.Errorf("%s takes true or false", e.Key)
		}
		if b {
			return 1, nil
		}
		return 0, nil
	}
	f, ok := v.(float64) // how encoding/json decodes a number
	if !ok || f != math.Trunc(f) {
		return 0, fmt.Errorf("%s takes a whole number", e.Key)
	}
	if f < float64(*e.Min) || f > float64(*e.Max) {
		return 0, fmt.Errorf("%s must be %d to %d %s", e.Key, *e.Min, *e.Max, e.Unit)
	}
	return int(f), nil
}

// fromTracker turns the tracker's values for this setting into the API's value.
// nil when one is missing, or they differ and no single value is true.
func (e *CatalogEntry) fromTracker(params map[string]string) any {
	first, ok := params[strconv.Itoa(e.Parameters[0])]
	if !ok {
		return nil
	}
	for _, id := range e.Parameters[1:] {
		if params[strconv.Itoa(id)] != first {
			return nil
		}
	}
	n, err := strconv.Atoi(first)
	if err != nil {
		return nil
	}
	if e.Type == TypeBool {
		return n != 0
	}
	return n
}
