package connector

import (
	"reflect"
	"strings"
	"testing"
	"time"
)

func shareHours() []Hours {
	var out []Hours
	for _, d := range []string{"mon", "tue", "wed", "thu", "fri"} {
		out = append(out, Hours{d + " 09:30", d + " 16:00"})
	}
	return out
}

func TestWeekUTC(t *testing.T) {
	const h, full = 3600, secondsOfDay
	winter := time.Date(2026, 12, 23, 10, 0, 0, 0, time.UTC)
	all := []TradingSession{{0, full}}
	shares := []TradingSession{{52200, 21 * h}}
	summer := []TradingSession{{48600, 20 * h}}
	for name, tc := range map[string]struct {
		now   time.Time
		zone  string
		hours []Hours
		want  Week
	}{
		"forex":           {winter, "America/New_York", []Hours{{"sun 17:00", "fri 17:00"}}, Week{{{22 * h, full}}, all, all, all, all, {{0, 22 * h}}, nil}},
		"shares":          {winter, "America/New_York", shareHours(), Week{nil, shares, shares, shares, shares, shares, nil}},
		"daily break":     {winter, "America/Chicago", []Hours{{"sun 17:00", "mon 16:00"}, {"mon 17:00", "tue 16:00"}}, Week{{{23 * h, full}}, {{0, 22 * h}, {23 * h, full}}, {{0, 22 * h}}, nil, nil, nil, nil}},
		"touching":        {winter, "UTC", []Hours{{"mon 08:00", "mon 12:00"}, {"mon 12:00", "mon 16:00"}}, Week{nil, {{8 * h, 16 * h}}, nil, nil, nil, nil, nil}},
		"never closes":    {winter, "UTC", []Hours{{"mon 00:00", "mon 00:00"}}, Week{all, all, all, all, all, all, all}},
		"skipped hour":    {time.Date(2026, 3, 8, 1, 0, 0, 0, time.UTC), "America/New_York", []Hours{{"sun 02:30", "sun 03:30"}}, Week{}},
		"repeated hour":   {time.Date(2026, 11, 1, 1, 0, 0, 0, time.UTC), "America/New_York", []Hours{{"sun 01:30", "sun 03:00"}}, Week{{{19800, 8 * h}}}},
		"summer time now": {time.Date(2026, 3, 6, 12, 0, 0, 0, time.UTC), "America/New_York", shareHours(), Week{nil, summer, summer, summer, summer, shares, nil}},
	} {
		got, err := WeekUTC(tc.now, tc.zone, tc.hours...)
		if err != nil || !reflect.DeepEqual(got, tc.want) {
			t.Errorf("%s: %v, %v", name, got, err)
		}
	}
	for _, bad := range []Hours{{"mon 9:30", "mon 16:00"}, {"mon 09:30", "mon 24:00"}, {"Mon 09:30", "mon 16:00"}} {
		if _, err := WeekUTC(winter, "UTC", bad); err == nil {
			t.Errorf("%v accepted", bad)
		}
	}
	if _, err := WeekUTC(winter, "Mars/Base"); err == nil {
		t.Error("an unknown zone is accepted")
	}
}

func TestWireScheduleRefusesWrongTables(t *testing.T) {
	keep := func(s string) string { return s }
	many := make([]TradingSession, 11)
	for i := range many {
		many[i] = TradingSession{i, i + 1}
	}
	for name, s := range map[string]SymbolSchedule{
		"no symbol":       {},
		"base alone":      {Symbol: "A", BaseCurrency: "EUR"},
		"small letters":   {Symbol: "A", ProfitCurrency: "usd"},
		"overlap":         {Symbol: "A", Sessions: &Week{{{0, 100}, {50, 200}}}},
		"backwards":       {Symbol: "A", Sessions: &Week{{{100, 100}}}},
		"before midnight": {Symbol: "A", Sessions: &Week{{{-1, 100}}}},
		"after the day":   {Symbol: "A", Sessions: &Week{{{0, 86401}}}},
		"eleven":          {Symbol: "A", Sessions: &Week{many}},
	} {
		if _, err := wireSchedule(s, keep); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	got, err := wireSchedule(SymbolSchedule{Symbol: "A", Sessions: &Week{}}, keep)
	if err != nil || len(got["sessions"].([][]map[string]any)) != 7 || got["sessions"].([][]map[string]any)[0] == nil {
		t.Errorf("an empty week: %v, %v (each day must be a list, not null)", got, err)
	}
}

type badSchedule struct{ fake }

func (*badSchedule) Schedule() {}

func TestScheduleOfAnotherSignatureIsRefused(t *testing.T) {
	w := newWorker(nil, &badSchedule{}, NewParams(nil), Credentials{})
	if err := w.checkOptional(); err == nil || !strings.Contains(err.Error(), "ScheduleProvider") {
		t.Fatal(err)
	}
}
