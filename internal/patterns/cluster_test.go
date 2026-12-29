package patterns

import "testing"

func TestExtractBestAnchorAndFilterClauses(t *testing.T) {
	sig := "io_uring sqe ring saturated (inflight=<num>/<num>) awaiting upstream TLS <num> Finished from <ip> [sha=<sha>]"
	anchor := extractBestAnchor(sig)
	if anchor != "io_uring sqe ring saturated (inflight=" {
		t.Fatalf("unexpected filter anchor: got %q", anchor)
	}

	compiled := "SELECT\n  _src.*\nFROM `meridian`.`runtime_logs` AS _src\nPREWHERE _src.`ts` >= toDateTime64('2026-12-29 10:00:00.000', 3)\n  AND _src.`service` = 'clearing-gateway'\nWHERE positionCaseInsensitive(_src.`message`, 'TLS') > 0\nORDER BY `ts` DESC\nLIMIT 500"
	pre, wh := extractFilterClauses(compiled)
	if pre != "_src.`ts` >= toDateTime64('2026-12-29 10:00:00.000', 3)\n  AND _src.`service` = 'clearing-gateway'" {
		t.Fatalf("unexpected prewhere extraction: %q", pre)
	}
	if wh != "positionCaseInsensitive(_src.`message`, 'TLS') > 0" {
		t.Fatalf("unexpected where extraction: %q", wh)
	}
}
