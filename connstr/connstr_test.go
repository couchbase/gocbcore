package connstr

import (
	"errors"
	"net"
	"testing"
)

func parseOrDie(t *testing.T, connStr string) ConnSpec {
	cs, err := Parse(connStr)
	if err != nil {
		t.Fatalf("Failed to parse %s: %v", connStr, err)
	}
	return cs
}

func resolveOrDie(t *testing.T, connSpec ConnSpec) ResolvedConnSpec {
	rcs, err := Resolve(connSpec)
	if err != nil {
		t.Fatalf("Failed to resolve %s: %v", connSpec, err)
	}
	return rcs
}

func checkSpec(t *testing.T, connStr string, expectedSpec ConnSpec, expectMemdHosts []Address, expectHttpHosts []Address, expectNSServerHost *Address, useSsl bool, checkHosts bool, checkStr bool) {
	cs := parseOrDie(t, connStr)

	if checkStr && cs.String() != connStr {
		t.Fatalf("ConnStr round-trip should match. %s != %s", cs.String(), connStr)
	}

	if cs.Scheme != expectedSpec.Scheme {
		t.Fatalf("Parsed incorrect scheme")
	}

	if len(cs.Addresses) != len(expectedSpec.Addresses) {
		t.Fatalf("Some addresses were not parsed")
	}

	for i, csAddr := range cs.Addresses {
		expectedAddr := expectedSpec.Addresses[i]

		if csAddr.Host != expectedAddr.Host {
			t.Fatalf("Parsed incorrect host. %s != %s", csAddr.Host, expectedAddr.Host)
		}

		if csAddr.Port != expectedAddr.Port {
			t.Fatalf("Parsed incorrect port. %d != %d", csAddr.Port, expectedAddr.Port)
		}
	}

	if cs.Bucket != expectedSpec.Bucket {
		t.Fatalf("Parsed incorrect bucket. %s != %s", cs.Bucket, expectedSpec.Bucket)
	}

	if len(cs.Options) != len(expectedSpec.Options) {
		t.Fatalf("Some options were not parsed")
	}

	for key, opts := range cs.Options {
		expectedOpts := expectedSpec.Options[key]

		if len(opts) != len(expectedOpts) {
			t.Fatalf("Some option values were not parsed")
		}

		for i, opt := range opts {
			expectedOpt := expectedOpts[i]

			if opt != expectedOpt {
				t.Fatalf("Parsed incorrect option value. %s != %s", opt, expectedOpt)
			}
		}
	}

	rcs := resolveOrDie(t, cs)

	if rcs.UseSsl != useSsl {
		t.Fatalf("Did not correctly mark SSL")
	}

	if checkHosts {
		if len(rcs.MemdHosts) != len(expectMemdHosts) {
			t.Fatalf("Some memd hosts were missing")
		}

		for i, host := range rcs.MemdHosts {
			expectHost := expectMemdHosts[i]

			if host.Host != expectHost.Host {
				t.Fatalf("Resolved incorrect memd host. %s != %s", host.Host, expectHost.Host)
			}

			if host.Port != expectHost.Port {
				t.Fatalf("Resolved incorrect memd port. %d != %d", host.Port, expectHost.Port)
			}
		}

		if len(rcs.HttpHosts) != len(expectHttpHosts) {
			t.Fatalf("Some http hosts were missing")
		}

		for i, host := range rcs.HttpHosts {
			expectHost := expectHttpHosts[i]

			if host.Host != expectHost.Host {
				t.Fatalf("Resolved incorrect http host. %s != %s", host.Host, expectHost.Host)
			}

			if host.Port != expectHost.Port {
				t.Fatalf("Resolved incorrect http port. %d != %d", host.Port, expectHost.Port)
			}
		}

		if (rcs.NSServerHost == nil) != (expectNSServerHost == nil) {
			t.Fatalf("Some ns_server hosts were missing")
		}

		if expectNSServerHost != nil {
			if rcs.NSServerHost.Host != expectNSServerHost.Host {
				t.Fatalf("Resolved incorrect ns_server host. %s != %s", rcs.NSServerHost.Host, expectNSServerHost.Host)
			}

			if rcs.NSServerHost.Port != expectNSServerHost.Port {
				t.Fatalf("Resolved incorrect ns_server port. %d != %d", rcs.NSServerHost.Port, expectNSServerHost.Port)
			}
		}
	}
}

func TestParseBasic(t *testing.T) {
	checkSpec(t, "couchbase://1.2.3.4", ConnSpec{
		Scheme: "couchbase",
		Addresses: []Address{
			{"1.2.3.4", -1}},
	}, []Address{
		{"1.2.3.4", DefaultMemdPort},
	}, []Address{
		{"1.2.3.4", DefaultHttpPort},
	}, nil, false, true, true)

	checkSpec(t, "couchbase://[2001:4860:4860::8888]", ConnSpec{
		Scheme: "couchbase",
		Addresses: []Address{
			{"[2001:4860:4860::8888]", -1}},
	}, []Address{
		{"[2001:4860:4860::8888]", DefaultMemdPort},
	}, []Address{
		{"[2001:4860:4860::8888]", DefaultHttpPort},
	}, nil, false, true, true)

	_, err := Parse("blah://foo.com")
	if err == nil {
		t.Fatalf("Expected error for bad scheme")
	}

	checkSpec(t, "couchbase://", ConnSpec{
		Scheme: "couchbase",
	}, []Address{
		{"127.0.0.1", DefaultMemdPort},
	}, []Address{
		{"127.0.0.1", DefaultHttpPort},
	}, nil, false, true, true)

	checkSpec(t, "couchbase://?", ConnSpec{
		Scheme: "couchbase",
	}, []Address{
		{"127.0.0.1", DefaultMemdPort},
	}, []Address{
		{"127.0.0.1", DefaultHttpPort},
	}, nil, false, true, false)

	checkSpec(t, "1.2.3.4", ConnSpec{
		Addresses: []Address{
			{"1.2.3.4", -1},
		},
	}, []Address{
		{"1.2.3.4", DefaultMemdPort},
	}, []Address{
		{"1.2.3.4", DefaultHttpPort},
	}, nil, false, true, true)

	checkSpec(t, "[2001:4860:4860::8888]", ConnSpec{
		Addresses: []Address{
			{"[2001:4860:4860::8888]", -1}},
	}, []Address{
		{"[2001:4860:4860::8888]", DefaultMemdPort},
	}, []Address{
		{"[2001:4860:4860::8888]", DefaultHttpPort},
	}, nil, false, true, true)

	checkSpec(t, "1.2.3.4:8091", ConnSpec{
		Addresses: []Address{
			{"1.2.3.4", 8091},
		},
	}, []Address{
		{"1.2.3.4", DefaultMemdPort},
	}, []Address{
		{"1.2.3.4", DefaultHttpPort},
	}, nil, false, true, true)

	cs := parseOrDie(t, "1.2.3.4:999")
	_, err = Resolve(cs)
	if err == nil {
		t.Fatalf("Expected error with non-default port without scheme")
	}
}

func TestParseHosts(t *testing.T) {
	checkSpec(t, "couchbase://foo.com,bar.com,baz.com", ConnSpec{
		Scheme: "couchbase",
		Addresses: []Address{
			{"foo.com", -1},
			{"bar.com", -1},
			{"baz.com", -1},
		},
	}, []Address{
		{"foo.com", DefaultMemdPort},
		{"bar.com", DefaultMemdPort},
		{"baz.com", DefaultMemdPort},
	}, []Address{
		{"foo.com", DefaultHttpPort},
		{"bar.com", DefaultHttpPort},
		{"baz.com", DefaultHttpPort},
	}, nil, false, true, true)

	checkSpec(t, "couchbase://[2001:4860:4860::8822],[2001:4860:4860::8833]:888", ConnSpec{
		Scheme: "couchbase",
		Addresses: []Address{
			{"[2001:4860:4860::8822]", -1},
			{"[2001:4860:4860::8833]", 888},
		},
	}, []Address{
		{"[2001:4860:4860::8822]", DefaultMemdPort},
		{"[2001:4860:4860::8833]", 888},
	}, []Address{
		{"[2001:4860:4860::8822]", DefaultHttpPort},
	}, nil, false, true, true)

	// Parse using legacy format
	cs := parseOrDie(t, "couchbase://foo.com:8091")
	_, err := Resolve(cs)
	if err == nil {
		t.Fatalf("Expected error for couchbase://XXX:8091")
	}

	checkSpec(t, "couchbase://foo.com:4444", ConnSpec{
		Scheme: "couchbase",
		Addresses: []Address{
			{"foo.com", 4444},
		},
	}, []Address{
		{"foo.com", 4444},
	}, nil, nil, false, true, true)

	checkSpec(t, "couchbases://foo.com:4444", ConnSpec{
		Scheme: "couchbases",
		Addresses: []Address{
			{"foo.com", 4444},
		},
	}, []Address{
		{"foo.com", 4444},
	}, []Address{}, nil, true, true, true)

	checkSpec(t, "couchbases://", ConnSpec{
		Scheme: "couchbases",
	}, []Address{
		{"127.0.0.1", DefaultSslMemdPort},
	}, []Address{
		{"127.0.0.1", DefaultSslHttpPort},
	}, nil, true, true, true)

	checkSpec(t, "couchbase://foo.com,bar.com:4444", ConnSpec{
		Scheme: "couchbase",
		Addresses: []Address{
			{"foo.com", -1},
			{"bar.com", 4444},
		},
	}, []Address{
		{"foo.com", DefaultMemdPort},
		{"bar.com", 4444},
	}, []Address{
		{"foo.com", DefaultHttpPort},
	}, nil, false, true, true)

	checkSpec(t, "couchbase://foo.com;bar.com;baz.com", ConnSpec{
		Scheme: "couchbase",
		Addresses: []Address{
			{"foo.com", -1},
			{"bar.com", -1},
			{"baz.com", -1},
		},
	}, []Address{
		{"foo.com", DefaultMemdPort},
		{"bar.com", DefaultMemdPort},
		{"baz.com", DefaultMemdPort},
	}, []Address{
		{"foo.com", DefaultHttpPort},
		{"bar.com", DefaultHttpPort},
		{"baz.com", DefaultHttpPort},
	}, nil, false, true, false)
}

func TestParseBucket(t *testing.T) {
	checkSpec(t, "couchbase://foo.com/user", ConnSpec{
		Scheme: "couchbase",
		Addresses: []Address{
			{"foo.com", -1},
		},
		Bucket: "user",
	}, nil, nil, nil, false, false, false)

	checkSpec(t, "couchbase://foo.com/user/", ConnSpec{
		Scheme: "couchbase",
		Addresses: []Address{
			{"foo.com", -1},
		},
		Bucket: "user/",
	}, nil, nil, nil, false, false, false)

	checkSpec(t, "couchbase:///default", ConnSpec{
		Scheme: "couchbase",
		Bucket: "default",
	}, nil, nil, nil, false, false, false)

	checkSpec(t, "couchbase:///default", ConnSpec{
		Scheme: "couchbase",
		Bucket: "default",
	}, nil, nil, nil, false, false, false)

	checkSpec(t, "couchbase:///default", ConnSpec{
		Scheme: "couchbase",
		Bucket: "default",
	}, nil, nil, nil, false, false, false)

	checkSpec(t, "couchbase:///default?", ConnSpec{
		Scheme: "couchbase",
		Bucket: "default",
	}, nil, nil, nil, false, false, false)

	checkSpec(t, "couchbase:///%2FUsers%2F?", ConnSpec{
		Scheme: "couchbase",
		Bucket: "/Users/",
	}, nil, nil, nil, false, false, false)
}

func TestOptionsPassthrough(t *testing.T) {
	checkSpec(t, "couchbase:///?foo=bar", ConnSpec{
		Scheme: "couchbase",
		Options: map[string][]string{
			"foo": {"bar"},
		},
	}, nil, nil, nil, false, false, false)

	checkSpec(t, "couchbase://?foo=bar", ConnSpec{
		Scheme: "couchbase",
		Options: map[string][]string{
			"foo": {"bar"},
		},
	}, nil, nil, nil, false, false, true)

	checkSpec(t, "couchbase://?foo=fooval&bar=barval", ConnSpec{
		Scheme: "couchbase",
		Options: map[string][]string{
			"foo": {"fooval"},
			"bar": {"barval"},
		},
	}, nil, nil, nil, false, false, false)

	checkSpec(t, "couchbase://?foo=fooval&bar=barval&", ConnSpec{
		Scheme: "couchbase",
		Options: map[string][]string{
			"foo": {"fooval"},
			"bar": {"barval"},
		},
	}, nil, nil, nil, false, false, false)

	checkSpec(t, "couchbase://?foo=val1&foo=val2&", ConnSpec{
		Scheme: "couchbase",
		Options: map[string][]string{
			"foo": {"val1", "val2"},
		},
	}, nil, nil, nil, false, false, false)
}

func TestParseNSServer(t *testing.T) {
	checkSpec(t, "ns_server://1.2.3.4", ConnSpec{
		Scheme: "ns_server",
		Addresses: []Address{
			{"1.2.3.4", -1}},
	}, []Address{}, []Address{}, &Address{
		"1.2.3.4", DefaultHttpPort,
	}, true, true, true)

	checkSpec(t, "ns_server://", ConnSpec{
		Scheme: "ns_server",
	}, []Address{}, []Address{}, &Address{
		"127.0.0.1", DefaultHttpPort,
	}, true, true, true)

	checkSpec(t, "ns_server://1.2.3.4:1234", ConnSpec{
		Scheme: "ns_server",
		Addresses: []Address{
			{"1.2.3.4", 1234}},
	}, []Address{}, []Address{}, &Address{
		"1.2.3.4", 1234,
	}, true, true, true)

	_, err := Parse("ns_server://1.2.3.4,1.2.3.5")
	if err == nil {
		t.Fatalf("Parse should fail for more than 1 address with ns_server scheme")
	}

	checkSpec(t, "ns_server://1.2.3.4:8091", ConnSpec{
		Scheme: "ns_server",
		Addresses: []Address{
			{"1.2.3.4", 8091},
		},
	}, []Address{}, []Address{}, &Address{
		"1.2.3.4", DefaultHttpPort,
	}, true, true, true)

}

func TestResolveRecordsSrvLookup(t *testing.T) {
	rcs := resolveOrDie(t, parseOrDie(t, "couchbases://cb.invalid"))
	if rcs.SrvRecord != nil {
		t.Fatalf("Expected the DNS SRV lookup for an .invalid hostname to find no records")
	}
	dnsErr, ok := errors.AsType[*net.DNSError](rcs.SrvLookupErr)
	if !ok {
		t.Fatalf("Expected a DNS error from the lookup, got %v", rcs.SrvLookupErr)
	}
	if dnsErr.Name != "_couchbases._tcp.cb.invalid" || !dnsErr.IsNotFound {
		t.Fatalf("Expected a not found DNS error for _couchbases._tcp.cb.invalid, got %v", dnsErr)
	}

	for _, connStr := range []string{"couchbase://10.0.0.1", "couchbase://cb.invalid:11210", "couchbase://a.invalid,b.invalid"} {
		if rcs := resolveOrDie(t, parseOrDie(t, connStr)); rcs.SrvLookupErr != nil {
			t.Fatalf("Expected no DNS SRV lookup for %s", connStr)
		}
	}
}
