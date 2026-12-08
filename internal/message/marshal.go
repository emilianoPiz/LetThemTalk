package message

import (
	"bytes"
	"strconv"
	"time"
)

// Marshal serializes msg into the canonical frontmatter + "---\n" + body format.
// It validates msg before serializing.
func Marshal(msg Message) ([]byte, error) {
	if err := msg.Validate(); err != nil {
		return nil, err
	}

	var buf bytes.Buffer
	buf.WriteString(FrontmatterDelimiter)
	buf.WriteByte('\n')

	writeKV(&buf, "id", msg.ID)
	writeKV(&buf, "timestamp", msg.Timestamp.UTC().Format(time.RFC3339Nano))
	writeKV(&buf, "from_agent", msg.FromAgent)
	writeKV(&buf, "to_agent", msg.ToAgent)
	writeKV(&buf, "thread_id", msg.ThreadID)
	writeKV(&buf, "hop_count", strconv.Itoa(msg.HopCount))
	writeKV(&buf, "max_hops", strconv.Itoa(msg.MaxHops))
	writeKV(&buf, "status", string(msg.Status))
	if msg.Signature != "" {
		writeKV(&buf, "signature", msg.Signature)
	}

	buf.WriteString(FrontmatterDelimiter)
	buf.WriteByte('\n')
	buf.WriteString(msg.Body)

	return buf.Bytes(), nil
}

func writeKV(buf *bytes.Buffer, key, val string) {
	buf.WriteString(key)
	buf.WriteString(": ")
	buf.WriteString(val)
	buf.WriteByte('\n')
}
