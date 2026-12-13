// Copyright 2026 Tamás Gulácsi. All rights reserved.
//
// SPDX-License-Identifier: AGPL-3.0

package main

import (
	"context"
	"strings"
	"testing"
)

type fakeExtractor struct {
	calls int
}

func (f *fakeExtractor) extract(ctx context.Context, raw []byte, media string) (string, error) {
	f.calls++
	switch {
	case media == "application/pdf":
		return "PDF TEXT", nil
	case strings.HasPrefix(media, "text/html"):
		return "HTML TEXT", nil
	}
	return "", errEmptyExtract
}

func TestParseMail(t *testing.T) {
	const message = `From: =?ISO-8859-2?Q?Kov=E1cs?= <k@example.hu>
To: a@b.hu
Subject: =?UTF-8?B?VGVzenQ=?=
Date: Mon, 2 Jan 2006 15:04:05 -0700
Message-ID: <1@example.hu>
MIME-Version: 1.0
Content-Type: multipart/mixed; boundary="b"

--b
Content-Type: text/plain; charset=ISO-8859-2
Content-Transfer-Encoding: quoted-printable

Hell=F3
--b
Content-Type: text/html; charset=utf-8
Content-Transfer-Encoding: base64

PGI+aGk8L2I+
--b
Content-Type: application/pdf; name="x.pdf"
Content-Transfer-Encoding: base64
Content-Disposition: attachment; filename="x.pdf"

JVBERi0=
--b
Content-Type: message/rfc822

From: nested@example.hu
Subject: Nested
Content-Type: text/plain

nested body
--b--
`
	var parts []part
	ex := &fakeExtractor{}
	if err := parseMail(context.Background(), ex, []byte(message), "mime.1", &parts); err != nil {
		t.Fatalf("parseMail: %+v", err)
	}
	byLoc := make(map[string]part, len(parts))
	for _, p := range parts {
		byLoc[p.loc] = p
	}
	if got := byLoc["mime.1.headers"]; got.headers["Subject"] != "Teszt" || !strings.Contains(got.body, "Kovács") {
		t.Errorf("headers part = %+v", got)
	}
	if got := byLoc["mime.1/part=1"]; got.body != "Helló" {
		t.Errorf("plain part body = %q", got.body)
	}
	if got := byLoc["mime.1/part=2"]; got.body != "HTML TEXT" || got.status != "ok" {
		t.Errorf("html part = %+v", got)
	}
	if got := byLoc["mime.1/part=3"]; got.body != "PDF TEXT" || got.status != "ok" || got.media != "application/pdf" {
		t.Errorf("pdf part = %+v", got)
	}
	if got := byLoc["mime.1/part=4"]; got.status != "archived" || got.title != "forwarded.eml" {
		t.Errorf("nested message part = %+v", got)
	}
	if got := byLoc["mime.1/part=4.message.headers"]; got.headers["Subject"] != "Nested" {
		t.Errorf("nested headers = %+v", got)
	}
	if got := byLoc["mime.1/part=4.message"]; got.body != "nested body" {
		t.Errorf("nested body = %+v", got)
	}
	if ex.calls != 2 {
		t.Errorf("extractor calls = %d, want 2", ex.calls)
	}
}

func TestDecodeTextDeclared(t *testing.T) {
	// "árvíztűrő" in ISO-8859-2; the charset label is authoritative.
	raw := []byte{0xE1, 0x72, 0x76, 0xED, 0x7A, 0x74, 0xFB, 0x72, 0xF5}
	if got := decodeText(raw, "ISO-8859-2"); got != "árvíztűrő" {
		t.Errorf("decodeText = %q", got)
	}
}

func TestSafeName(t *testing.T) {
	for in, want := range map[string]string{
		`..\..\etc\passwd`: "passwd",
		"../../x.eml":      "x.eml",
		"a/b/c.pdf":        "c.pdf",
		"..":               "",
	} {
		if got := safeName(in); got != want {
			t.Errorf("safeName(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestSplitAt(t *testing.T) {
	const text = "aa bb cc dd ee ff gg"
	var chunks []string
	chunks = splitAt(chunks, text, 5)
	if got := strings.Join(chunks, ""); got != text {
		t.Errorf("rejoined = %q, want %q", got, text)
	}
	for _, chunk := range chunks {
		if len(chunk) > 5 {
			t.Errorf("chunk %q is longer than 5 bytes", chunk)
		}
	}
}
