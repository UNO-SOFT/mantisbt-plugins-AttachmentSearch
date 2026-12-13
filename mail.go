// Copyright 2026 Tamás Gulácsi. All rights reserved.
//
// SPDX-License-Identifier: AGPL-3.0

package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"mime"
	"mime/multipart"
	"mime/quotedprintable"
	"net/mail"
	"net/textproto"
	"path"
	"strings"
	"time"
	"unicode/utf8"

	"golang.org/x/net/html/charset"
)

const maxPartContent = 20 << 20

var errEmptyExtract = errors.New("empty extraction")

var words = mime.WordDecoder{CharsetReader: charset.NewReaderLabel}

// part is one searchable (and usually downloadable) piece of a source: a MIME
// body, a decoded header block, a nested message or an attachment.
type part struct {
	loc, parent, title, date, body, status, media, err string
	headers                                            map[string]string
	raw                                                []byte
}

type extractor interface {
	extract(ctx context.Context, raw []byte, media string) (string, error)
}

// mailParser turns an RFC 822 message into parts. It does not touch the
// database; indexer.indexMail stores the result in one transaction.
type mailParser struct {
	ex extractor
}

func parseMail(ctx context.Context, ex extractor, raw []byte, loc string, out *[]part) error {
	return mailParser{ex: ex}.parse(ctx, raw, loc, "", 0, out)
}

func (mp mailParser) parse(ctx context.Context, raw []byte, loc, parent string, depth int, out *[]part) error {
	if depth > 32 {
		return errors.New("MIME nesting too deep")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	m, err := mail.ReadMessage(bytes.NewReader(raw))
	if err != nil {
		return err
	}
	date := m.Header.Get("Date")
	if d, e := m.Header.Date(); e == nil {
		date = d.UTC().Format(time.RFC3339)
	}
	subject := decoded(m.Header.Get("Subject"))

	headers := make(map[string]string, 11)
	var meta bytes.Buffer
	meta.WriteString(subject)
	meta.WriteByte('\n')
	for _, key := range []string{
		"From", "To", "Cc", "Bcc", "Reply-To", "Date", "Subject",
		"Message-ID", "In-Reply-To", "References", "Content-Type",
	} {
		value := decoded(m.Header.Get(key))
		if value != "" {
			headers[key] = value
		}
		meta.WriteString(key)
		meta.WriteString(": ")
		meta.WriteString(value)
		meta.WriteByte('\n')
	}
	*out = append(*out, part{
		loc:     loc + ".headers",
		parent:  loc,
		title:   subject,
		date:    date,
		body:    meta.String(),
		raw:     meta.Bytes(),
		status:  "ok",
		headers: headers,
	})
	return mp.walkPart(ctx, textproto.MIMEHeader(m.Header), m.Body, loc, parent, subject, date, depth, out)
}

func (mp mailParser) walkPart(ctx context.Context, h textproto.MIMEHeader, reader io.Reader, loc, parent, subject, date string, depth int, out *[]part) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	ct := h.Get("Content-Type")
	if ct == "" {
		ct = "text/plain"
	}
	typ, params, err := mime.ParseMediaType(ct)
	if err != nil {
		return err
	}
	switch strings.ToLower(strings.TrimSpace(h.Get("Content-Transfer-Encoding"))) {
	case "base64":
		reader = base64.NewDecoder(base64.StdEncoding, reader)
	case "quoted-printable":
		reader = quotedprintable.NewReader(reader)
	}
	if strings.HasPrefix(typ, "multipart/") {
		if params["boundary"] == "" {
			return errors.New("missing MIME boundary")
		}
		mr := multipart.NewReader(reader, params["boundary"])
		for i := 1; ; i++ {
			child, e := mr.NextRawPart()
			if e == io.EOF {
				return nil
			}
			if e != nil {
				return fmt.Errorf("read MIME child %s.%d: %w", loc, i, e)
			}
			if e = mp.walkPart(ctx, child.Header, child,
				fmt.Sprintf("%s/part=%d", loc, i), loc, subject, date, depth, out); e != nil {
				return e
			}
		}
	}
	raw, err := io.ReadAll(reader)
	if err != nil {
		return err
	}
	_, disp, _ := mime.ParseMediaType(h.Get("Content-Disposition"))
	name := safeName(decoded(disp["filename"]))
	if name == "" {
		name = safeName(decoded(params["name"]))
	}
	p := part{loc: loc, parent: parent, title: name, date: date, raw: raw, status: "ok", media: typ}
	switch {
	case typ == "message/rfc822" || strings.EqualFold(path.Ext(name), ".eml"):
		if p.title == "" {
			p.title = "forwarded.eml"
		}
		// Keep the nested message itself (headers and all), then index its
		// parts under a distinct locator.
		p.status = "archived"
		*out = append(*out, p)
		return mp.parse(ctx, raw, loc+".message", loc, depth+1, out)
	case typ == "text/plain":
		if p.title == "" {
			p.title = subject
		}
		if p.title == "" {
			p.title = "message.txt"
		}
		p.body = decodeText(raw, params["charset"])
	case typ == "text/html":
		if p.title == "" {
			p.title = subject
		}
		if p.title == "" {
			p.title = "message.html"
		}
		mp.document(ctx, &p, ct)
	default:
		if p.title == "" {
			p.title = typ
		}
		mp.keepFile(ctx, &p, typ)
	}
	*out = append(*out, p)
	return nil
}

func (mp mailParser) document(ctx context.Context, p *part, media string) {
	p.media = media
	body, err := mp.ex.extract(ctx, p.raw, media)
	if err != nil {
		p.status = "retry"
		p.err = err.Error()
		slog.Warn("extract document", "document", p.loc, "title", p.title, "media", media, "error", err)
		return
	}
	if len(body) > maxPartContent {
		body = body[:maxPartContent]
	}
	p.body = sanitizeUTF8(body)
	p.status = "ok"
}

// mediaByExt maps the extensions that historically arrived with a generic or
// missing Content-Type. Values must match entries in extractableTypes.
var mediaByExt = map[string]string{
	".doc":  "application/msword",
	".docx": "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
	".xls":  "application/vnd.ms-excel",
	".xlsx": "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
	".rtf":  "application/rtf",
	".odt":  "application/vnd.oasis.opendocument.text",
	".ods":  "application/vnd.oasis.opendocument.spreadsheet",
	".pdf":  "application/pdf",
	".html": "text/html",
	".htm":  "text/html",
	".txt":  "text/plain",
	".log":  "text/plain",
}

var extractableTypes = map[string]bool{
	"application/msword": true,
	"application/vnd.openxmlformats-officedocument.wordprocessingml.document": true,
	"application/vnd.ms-excel": true,
	"application/vnd.openxmlformats-officedocument.spreadsheetml.sheet": true,
	"application/rtf":                                true,
	"application/vnd.oasis.opendocument.text":        true,
	"application/vnd.oasis.opendocument.spreadsheet": true,
	"application/pdf":                                true,
	"text/html":                                      true,
	"application/xhtml+xml":                          true,
}

func (mp mailParser) keepFile(ctx context.Context, p *part, media string) {
	if t := mediaByExt[strings.ToLower(path.Ext(p.title))]; t != "" {
		media = t
	}
	p.media = media
	switch {
	case media == "text/plain":
		p.body = decodeText(p.raw, "")
		p.status = "ok"
	case extractableTypes[media]:
		mp.document(ctx, p, media)
	default:
		p.status = "archived"
	}
}

func decoded(s string) string {
	if v, e := words.DecodeHeader(s); e == nil {
		return sanitizeUTF8(v)
	}
	return sanitizeUTF8(s)
}

// decodeText decodes a text part using its declared charset, falling back to
// content sniffing for historical mail with no charset label.
func decodeText(raw []byte, cs string) string {
	if cs != "" {
		if r, err := charset.NewReaderLabel(cs, bytes.NewReader(raw)); err == nil {
			if b, err := io.ReadAll(r); err == nil {
				return sanitizeUTF8(string(b))
			}
		}
	}
	if utf8.Valid(raw) {
		return string(raw)
	}
	if enc, _, _ := charset.DetermineEncoding(raw, ""); enc != nil {
		if b, err := enc.NewDecoder().Bytes(raw); err == nil {
			return sanitizeUTF8(string(b))
		}
	}
	return sanitizeUTF8(string(raw))
}

func sanitizeUTF8(s string) string {
	// PostgreSQL text columns cannot contain NUL bytes.
	if strings.IndexByte(s, 0) >= 0 {
		s = strings.ReplaceAll(s, "\x00", "")
	}
	if utf8.ValidString(s) {
		return s
	}
	return strings.ToValidUTF8(s, "\uFFFD")
}

func safeName(name string) string {
	if name == "" {
		return ""
	}
	name = path.Base(strings.ReplaceAll(name, `\`, "/"))
	switch name {
	case ".", "..", "/":
		return ""
	}
	return name
}

// headersJSON returns the decoded headers as JSON for the headers JSONB
// column, or nil when the part is not a header block.
func headersJSON(h map[string]string) ([]byte, error) {
	if h == nil {
		return nil, nil
	}
	return json.Marshal(h)
}
