package connector

import (
	"fmt"
	"regexp"
	"slices"
	"strings"
	"time"
	_ "time/tzdata" // the container may have no time zone files
)

const (
	secondsOfDay = 86400
	maxSessions  = 10 // of one weekday
	maxSchedules = 50 // symbols of one schedule call
)

// Hours is an opening and a closing time in the exchange's own time, such as
// {"sun 17:00", "fri 16:00"} or {"mon 09:30", "mon 16:00"}.
type Hours struct{ Opens, Closes string }

var (
	localRE  = regexp.MustCompile(`^(sun|mon|tue|wed|thu|fri|sat) ([01][0-9]|2[0-3]):[0-5][0-9]$`)
	weekdays = []string{"sun", "mon", "tue", "wed", "thu", "fri", "sat"}
)

// WeekUTC converts opening hours in a time zone (an IANA name) to a Week.
// Each weekday holds the hours of the next such day in UTC, the day of now
// included, so call it with the present time at every Schedule call: that
// keeps it right when summer time changes. Holidays are not part of it.
func WeekUTC(now time.Time, zone string, hours ...Hours) (Week, error) {
	var week Week
	loc, err := time.LoadLocation(zone)
	if err != nil {
		return week, err
	}
	y, m, d := now.UTC().Date()
	today := time.Date(y, m, d, 0, 0, 0, 0, time.UTC)
	type span struct{ from, to time.Time }
	var spans []span
	for _, h := range hours {
		od, oh, om, err1 := localTime(h.Opens)
		cd, ch, cm, err2 := localTime(h.Closes)
		if err1 != nil || err2 != nil {
			return week, fmt.Errorf("hours are such as {\"mon 09:30\", \"mon 16:00\"}, not %q", []string{h.Opens, h.Closes})
		}
		length := (int(cd-od) + 7) % 7
		if length == 0 && ch*60+cm <= oh*60+om {
			length = 7
		}
		for back := -9; back < 9; back++ {
			if day := today.AddDate(0, 0, back); day.Weekday() == od {
				y, m, d := day.Date()
				spans = append(spans, span{localUTC(time.Date(y, m, d, oh, om, 0, 0, time.UTC), loc), localUTC(time.Date(y, m, d+length, ch, cm, 0, 0, time.UTC), loc)})
			}
		}
	}
	slices.SortFunc(spans, func(a, b span) int { return a.from.Compare(b.from) })
	for n := range 7 {
		start := today.AddDate(0, 0, n)
		var day []TradingSession
		for _, s := range spans {
			from, to := max(0, int(s.from.Sub(start)/time.Second)), min(secondsOfDay, int(s.to.Sub(start)/time.Second))
			if from >= to {
				continue
			}
			if k := len(day); k > 0 && from <= day[k-1].To {
				day[k-1].To = max(day[k-1].To, to)
				continue
			}
			day = append(day, TradingSession{from, to})
		}
		week[start.Weekday()] = day
	}
	return week, nil
}

// localUTC is the instant of a wall clock time (written as UTC) in loc. A time
// that a change of summer time skips or repeats is read with the offset before
// the change, as Python's datetime does.
func localUTC(wall time.Time, loc *time.Location) time.Time {
	at := func(near time.Time) time.Time {
		_, offset := near.In(loc).Zone()
		return wall.Add(-time.Duration(offset) * time.Second)
	}
	before, after := at(wall.Add(-24*time.Hour)), at(wall.Add(24*time.Hour))
	if !at(before).Equal(before) && at(after).Equal(after) {
		return after
	}
	return before
}

func localTime(s string) (day time.Weekday, hour, minute int, err error) {
	if !localRE.MatchString(s) {
		return 0, 0, 0, fmt.Errorf("bad time %q", s)
	}
	name, clock, _ := strings.Cut(s, " ")
	_, err = fmt.Sscanf(clock, "%d:%d", &hour, &minute)
	return time.Weekday(slices.Index(weekdays, name)), hour, minute, err
}
