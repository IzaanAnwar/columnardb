package main

// fastTimestamp parses the layouts columnardb.ParseTime accepts in their
// common fixed-width forms, returning epoch milliseconds:
//
//	2006-01-02
//	2006-01-02T15:04:05[.fffffffff][Z|±07:00]
//	2006-01-02 15:04:05[.fffffffff]
//
// It reports false for anything else, including values ParseTime would
// accept in a looser form, so callers fall back to ParseTime.
func fastTimestamp(s string) (int64, bool) {
	if len(s) < 10 {
		return 0, false
	}
	year, ok1 := digits(s[0:4])
	month, ok2 := digits(s[5:7])
	day, ok3 := digits(s[8:10])
	if !ok1 || !ok2 || !ok3 || s[4] != '-' || s[7] != '-' ||
		month < 1 || month > 12 || day < 1 || day > daysIn(month, year) {
		return 0, false
	}
	ms := daysFromCivil(year, month, day) * 86_400_000
	if len(s) == 10 {
		return ms, true
	}
	clock, ok := parseClock(s[10:])
	if !ok {
		return 0, false
	}
	return ms + clock, true
}

// parseClock parses "Thh:mm:ss[.f][zone]" or " hh:mm:ss[.f]" into
// milliseconds since midnight UTC.
func parseClock(s string) (int64, bool) {
	if len(s) < 9 || s[3] != ':' || s[6] != ':' {
		return 0, false
	}
	sep := s[0]
	h, ok1 := digits(s[1:3])
	m, ok2 := digits(s[4:6])
	sec, ok3 := digits(s[7:9])
	if sep != 'T' && sep != ' ' || !ok1 || !ok2 || !ok3 || h > 23 || m > 59 || sec > 59 {
		return 0, false
	}
	ms := int64(h*3600+m*60+sec) * 1000
	rest := s[9:]
	if len(rest) >= 2 && rest[0] == '.' {
		n := 1
		for n < len(rest) && rest[n] >= '0' && rest[n] <= '9' {
			n++
		}
		if n == 1 || n > 10 {
			return 0, false
		}
		ms += fractionMillis(rest[1:n])
		rest = rest[n:]
	}
	if len(rest) == 0 {
		return ms, true
	}
	if sep != 'T' {
		return 0, false
	}
	offset, ok := parseZone(rest)
	return ms - offset, ok
}

// fractionMillis truncates a fraction of a second to milliseconds, as
// time.Time.UnixMilli does.
func fractionMillis(f string) int64 {
	var ms int64
	for i := 0; i < 3; i++ {
		ms *= 10
		if i < len(f) {
			ms += int64(f[i] - '0')
		}
	}
	return ms
}

// parseZone returns the offset east of UTC in milliseconds.
func parseZone(s string) (int64, bool) {
	if s == "Z" {
		return 0, true
	}
	if len(s) != 6 || s[0] != '+' && s[0] != '-' || s[3] != ':' {
		return 0, false
	}
	h, ok1 := digits(s[1:3])
	m, ok2 := digits(s[4:6])
	if !ok1 || !ok2 || h > 23 || m > 59 {
		return 0, false
	}
	off := int64(h*3600+m*60) * 1000
	if s[0] == '-' {
		off = -off
	}
	return off, true
}

func digits(s string) (int, bool) {
	n := 0
	for i := 0; i < len(s); i++ {
		d := s[i] - '0'
		if d > 9 {
			return 0, false
		}
		n = n*10 + int(d)
	}
	return n, true
}

func daysIn(month, year int) int {
	switch month {
	case 2:
		if year%4 == 0 && (year%100 != 0 || year%400 == 0) {
			return 29
		}
		return 28
	case 4, 6, 9, 11:
		return 30
	}
	return 31
}

// daysFromCivil counts days from 1970-01-01 in the proleptic Gregorian
// calendar (Howard Hinnant's algorithm).
func daysFromCivil(y, m, d int) int64 {
	if m <= 2 {
		y--
	}
	era := y / 400
	if y < 0 && y%400 != 0 {
		era--
	}
	yoe := y - era*400
	mp := (m + 9) % 12
	doy := (153*mp+2)/5 + d - 1
	doe := yoe*365 + yoe/4 - yoe/100 + doy
	return int64(era)*146097 + int64(doe) - 719468
}
