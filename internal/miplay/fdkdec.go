package miplay

/*
#cgo CFLAGS: -I/usr/include/fdk-aac
#cgo LDFLAGS: -lfdk-aac
#include <stdlib.h>
#include <fdk-aac/aacdecoder_lib.h>

// goFdkDecode decodes one AAC ADTS frame.
// Returns:
//   > 0 : number of INT_PCM samples (interleaved) written into out
//   == 0: need more bits
//   < 0 : decode error
static int goFdkDecode(HANDLE_AACDECODER dec, const unsigned char *in,
                       unsigned int inLen, unsigned int *bytesValid,
                       INT_PCM *out, int outCapacity, int *channels,
                       int *sampleRate) {
    UINT bv = *bytesValid;
    AAC_DECODER_ERROR err = aacDecoder_Fill(dec, (UCHAR**)&in, &inLen, &bv);
    *bytesValid = (bv > inLen) ? 0 : bv;
    if (err != AAC_DEC_OK) {
        return -1;
    }
    int rc = aacDecoder_DecodeFrame(dec, out, outCapacity, 0);
    if (rc == AAC_DEC_NOT_ENOUGH_BITS) {
        return 0;
    }
    if (rc != AAC_DEC_OK) {
        return -2;
    }
    CStreamInfo *si = aacDecoder_GetStreamInfo(dec);
    if (si) {
        *channels = si->numChannels;
        *sampleRate = si->sampleRate;
        return si->frameSize * si->numChannels;
    }
    return -3;
}

static HANDLE_AACDECODER goFdkOpen(void) {
    return aacDecoder_Open(TT_MP4_ADTS, 1);
}

static void goFdkClose(HANDLE_AACDECODER dec) {
    aacDecoder_Close(dec);
}
*/
import "C"

import (
	"fmt"
	"unsafe"
)

// fdkDecoder is the in-process fdk-aac (libfdk-aac) decoder — the same
// decoder library the Xiaomi PC receiver loads (fdk-aac.dll). It decodes
// ADTS AAC frames to s16le PCM directly in Go.
type fdkDecoder struct {
	dec      C.HANDLE_AACDECODER
	outBuf   []C.INT_PCM
	channels int
	rate     int
}

func newFdkDecoder() (*fdkDecoder, error) {
	h := C.goFdkOpen()
	if h == nil {
		return nil, fmt.Errorf("fdk-aac: aacDecoder_Open failed")
	}
	return &fdkDecoder{dec: h, outBuf: make([]C.INT_PCM, 8192)}, nil
}

func (d *fdkDecoder) Close() {
	if d.dec != nil {
		C.goFdkClose(d.dec)
		d.dec = nil
	}
}

// Decode feeds one ADTS frame (or a chunk of ADTS data) and returns PCM
// samples (interleaved s16le). The number of bytes consumed is returned.
func (d *fdkDecoder) Decode(adts []byte) (pcm []byte, consumed int) {
	if len(adts) == 0 {
		return nil, 0
	}
	in := C.CBytes(adts)
	defer C.free(in)
	inLen := C.uint(len(adts))
	bytesValid := C.uint(len(adts))
	var ch, rate C.int
	n := C.goFdkDecode(d.dec, (*C.uchar)(in), inLen, &bytesValid,
		&d.outBuf[0], C.int(len(d.outBuf)), &ch, &rate)
	consumed = len(adts) - int(bytesValid)
	if n > 0 {
		d.channels = int(ch)
		d.rate = int(rate)
		pcm = unsafe.Slice((*byte)(unsafe.Pointer(&d.outBuf[0])), int(n)*2)
		// copy so the caller owns the slice
		cp := make([]byte, len(pcm))
		copy(cp, pcm)
		pcm = cp
	}
	return pcm, consumed
}
