package main

import (
	"bytes"
	"compress/gzip"
	"crypto/aes"
	"crypto/cipher"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"errors"
	"io"
	"unicode/utf8"
)

const (
	maxWireBytes  = 16 << 20
	maxClearBytes = 32 << 20
)

var errPacket = errors.New("invalid encrypted packet")

// Both the signature and the AEAD bind this batch to its original branch and
// exact predecessor. The metadata is reconstructed locally, never sent in clear.
func packetContext(key []byte, channel, device, parent string) (cipher.AEAD, []byte, error) {
	if len(key) != 32 || channel == "" || device == "" || !utf8.ValidString(channel) || !utf8.ValidString(device) || !utf8.ValidString(parent) {
		return nil, nil, errPacket
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, nil, err
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, nil, err
	}
	header, err := json.Marshal([4]string{"twinctx-sync/v1", channel, device, parent})
	return aead, header, err
}

func seal(key []byte, signer ed25519.PrivateKey, channel, device, parent string, records []json.RawMessage) ([]byte, error) {
	aead, header, err := packetContext(key, channel, device, parent)
	if err != nil || len(signer) != ed25519.PrivateKeySize || len(records) == 0 {
		return nil, errPacket
	}
	data, err := json.Marshal(records)
	if err != nil || len(data) > maxClearBytes {
		return nil, errPacket
	}
	var compressed bytes.Buffer
	zw := gzip.NewWriter(&compressed)
	if _, err := zw.Write(data); err != nil {
		return nil, err
	}
	if err := zw.Close(); err != nil {
		return nil, err
	}
	if compressed.Len()+aead.NonceSize()+aead.Overhead()+ed25519.SignatureSize > maxWireBytes {
		return nil, errPacket
	}
	nonce := make([]byte, aead.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return nil, err
	}
	body := aead.Seal(nonce, nonce, compressed.Bytes(), header)
	sig := ed25519.Sign(signer, append(header, body...))
	return append(body, sig...), nil
}

func unseal(key []byte, signer ed25519.PublicKey, channel, device, parent string, blob []byte) ([]json.RawMessage, error) {
	aead, header, err := packetContext(key, channel, device, parent)
	if err != nil || len(signer) != ed25519.PublicKeySize || len(blob) > maxWireBytes ||
		len(blob) < aead.NonceSize()+aead.Overhead()+ed25519.SignatureSize {
		return nil, errPacket
	}
	end := len(blob) - ed25519.SignatureSize
	body, sig := blob[:end], blob[end:]
	if !ed25519.Verify(signer, append(header, body...), sig) {
		return nil, errPacket
	}
	compressed, err := aead.Open(nil, body[:aead.NonceSize()], body[aead.NonceSize():], header)
	if err != nil {
		return nil, errPacket
	}
	zr, err := gzip.NewReader(bytes.NewReader(compressed))
	if err != nil {
		return nil, errPacket
	}
	defer zr.Close()
	data, err := io.ReadAll(io.LimitReader(zr, maxClearBytes+1))
	if err != nil || len(data) > maxClearBytes {
		return nil, errPacket
	}
	var records []json.RawMessage
	if err := json.Unmarshal(data, &records); err != nil || len(records) == 0 {
		return nil, errPacket
	}
	return records, nil
}
