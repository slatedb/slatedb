package slatedb

// #include <slatedb.h>
import "C"

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"reflect"
	"runtime"
	"runtime/cgo"
	"sync"
	"sync/atomic"
	"unsafe"
)

// This is needed, because as of go 1.24
// type RustBuffer C.RustBuffer cannot have methods,
// RustBuffer is treated as non-local type
type GoRustBuffer struct {
	inner C.RustBuffer
}

type RustBufferI interface {
	AsReader() *bytes.Reader
	Free()
	ToGoBytes() []byte
	Data() unsafe.Pointer
	Len() uint64
	Capacity() uint64
}

// C.RustBuffer fields exposed as an interface so they can be accessed in different Go packages.
// See https://github.com/golang/go/issues/13467
type ExternalCRustBuffer interface {
	Data() unsafe.Pointer
	Len() uint64
	Capacity() uint64
}

func RustBufferFromC(b C.RustBuffer) ExternalCRustBuffer {
	return GoRustBuffer{
		inner: b,
	}
}

func CFromRustBuffer(b ExternalCRustBuffer) C.RustBuffer {
	return C.RustBuffer{
		capacity: C.uint64_t(b.Capacity()),
		len:      C.uint64_t(b.Len()),
		data:     (*C.uchar)(b.Data()),
	}
}

func RustBufferFromExternal(b ExternalCRustBuffer) GoRustBuffer {
	return GoRustBuffer{
		inner: C.RustBuffer{
			capacity: C.uint64_t(b.Capacity()),
			len:      C.uint64_t(b.Len()),
			data:     (*C.uchar)(b.Data()),
		},
	}
}

func (cb GoRustBuffer) Capacity() uint64 {
	return uint64(cb.inner.capacity)
}

func (cb GoRustBuffer) Len() uint64 {
	return uint64(cb.inner.len)
}

func (cb GoRustBuffer) Data() unsafe.Pointer {
	return unsafe.Pointer(cb.inner.data)
}

func (cb GoRustBuffer) AsReader() *bytes.Reader {
	b := unsafe.Slice((*byte)(cb.inner.data), C.uint64_t(cb.inner.len))
	return bytes.NewReader(b)
}

func (cb GoRustBuffer) Free() {
	rustCall(func(status *C.RustCallStatus) bool {
		C.ffi_slatedb_uniffi_rustbuffer_free(cb.inner, status)
		return false
	})
}

func (cb GoRustBuffer) ToGoBytes() []byte {
	return C.GoBytes(unsafe.Pointer(cb.inner.data), C.int(cb.inner.len))
}

func stringToRustBuffer(str string) C.RustBuffer {
	return bytesToRustBuffer([]byte(str))
}

func bytesToRustBuffer(b []byte) C.RustBuffer {
	if len(b) == 0 {
		return C.RustBuffer{}
	}
	// We can pass the pointer along here, as it is pinned
	// for the duration of this call
	foreign := C.ForeignBytes{
		len:  C.int(len(b)),
		data: (*C.uchar)(unsafe.Pointer(&b[0])),
	}

	return rustCall(func(status *C.RustCallStatus) C.RustBuffer {
		return C.ffi_slatedb_uniffi_rustbuffer_from_bytes(foreign, status)
	})
}

type BufLifter[GoType any] interface {
	Lift(value RustBufferI) GoType
}

type BufLowerer[GoType any] interface {
	Lower(value GoType) C.RustBuffer
}

type BufReader[GoType any] interface {
	Read(reader io.Reader) GoType
}

type BufWriter[GoType any] interface {
	Write(writer io.Writer, value GoType)
}

func LowerIntoRustBuffer[GoType any](bufWriter BufWriter[GoType], value GoType) C.RustBuffer {
	// This might be not the most efficient way but it does not require knowing allocation size
	// beforehand
	var buffer bytes.Buffer
	bufWriter.Write(&buffer, value)

	bytes, err := io.ReadAll(&buffer)
	if err != nil {
		panic(fmt.Errorf("reading written data: %w", err))
	}
	return bytesToRustBuffer(bytes)
}

func LiftFromRustBuffer[GoType any](bufReader BufReader[GoType], rbuf RustBufferI) GoType {
	defer rbuf.Free()
	reader := rbuf.AsReader()
	item := bufReader.Read(reader)
	if reader.Len() > 0 {
		// TODO: Remove this
		leftover, _ := io.ReadAll(reader)
		panic(fmt.Errorf("Junk remaining in buffer after lifting: %s", string(leftover)))
	}
	return item
}

func rustCallWithError[E any, U any](converter BufReader[E], callback func(*C.RustCallStatus) U) (U, E) {
	var status C.RustCallStatus
	returnValue := callback(&status)
	err := checkCallStatus(converter, status)
	return returnValue, err
}

func checkCallStatus[E any](converter BufReader[E], status C.RustCallStatus) E {
	switch status.code {
	case 0:
		var zero E
		return zero
	case 1:
		return LiftFromRustBuffer(converter, GoRustBuffer{inner: status.errorBuf})
	case 2:
		// when the rust code sees a panic, it tries to construct a rustBuffer
		// with the message.  but if that code panics, then it just sends back
		// an empty buffer.
		if status.errorBuf.len > 0 {
			panic(fmt.Errorf("%s", FfiConverterStringINSTANCE.Lift(GoRustBuffer{inner: status.errorBuf})))
		} else {
			panic(fmt.Errorf("Rust panicked while handling Rust panic"))
		}
	default:
		panic(fmt.Errorf("unknown status code: %d", status.code))
	}
}

func checkCallStatusUnknown(status C.RustCallStatus) error {
	switch status.code {
	case 0:
		return nil
	case 1:
		panic(fmt.Errorf("function not returning an error returned an error"))
	case 2:
		// when the rust code sees a panic, it tries to construct a C.RustBuffer
		// with the message.  but if that code panics, then it just sends back
		// an empty buffer.
		if status.errorBuf.len > 0 {
			panic(fmt.Errorf("%s", FfiConverterStringINSTANCE.Lift(GoRustBuffer{
				inner: status.errorBuf,
			})))
		} else {
			panic(fmt.Errorf("Rust panicked while handling Rust panic"))
		}
	default:
		return fmt.Errorf("unknown status code: %d", status.code)
	}
}

func rustCall[U any](callback func(*C.RustCallStatus) U) U {
	returnValue, err := rustCallWithError[error](nil, callback)
	if err != nil {
		panic(err)
	}
	return returnValue
}

type NativeError interface {
	AsError() error
}

func writeInt8(writer io.Writer, value int8) {
	if err := binary.Write(writer, binary.BigEndian, value); err != nil {
		panic(err)
	}
}

func writeUint8(writer io.Writer, value uint8) {
	if err := binary.Write(writer, binary.BigEndian, value); err != nil {
		panic(err)
	}
}

func writeInt16(writer io.Writer, value int16) {
	if err := binary.Write(writer, binary.BigEndian, value); err != nil {
		panic(err)
	}
}

func writeUint16(writer io.Writer, value uint16) {
	if err := binary.Write(writer, binary.BigEndian, value); err != nil {
		panic(err)
	}
}

func writeInt32(writer io.Writer, value int32) {
	if err := binary.Write(writer, binary.BigEndian, value); err != nil {
		panic(err)
	}
}

func writeUint32(writer io.Writer, value uint32) {
	if err := binary.Write(writer, binary.BigEndian, value); err != nil {
		panic(err)
	}
}

func writeInt64(writer io.Writer, value int64) {
	if err := binary.Write(writer, binary.BigEndian, value); err != nil {
		panic(err)
	}
}

func writeUint64(writer io.Writer, value uint64) {
	if err := binary.Write(writer, binary.BigEndian, value); err != nil {
		panic(err)
	}
}

func writeFloat32(writer io.Writer, value float32) {
	if err := binary.Write(writer, binary.BigEndian, value); err != nil {
		panic(err)
	}
}

func writeFloat64(writer io.Writer, value float64) {
	if err := binary.Write(writer, binary.BigEndian, value); err != nil {
		panic(err)
	}
}

func readInt8(reader io.Reader) int8 {
	var result int8
	if err := binary.Read(reader, binary.BigEndian, &result); err != nil {
		panic(err)
	}
	return result
}

func readUint8(reader io.Reader) uint8 {
	var result uint8
	if err := binary.Read(reader, binary.BigEndian, &result); err != nil {
		panic(err)
	}
	return result
}

func readInt16(reader io.Reader) int16 {
	var result int16
	if err := binary.Read(reader, binary.BigEndian, &result); err != nil {
		panic(err)
	}
	return result
}

func readUint16(reader io.Reader) uint16 {
	var result uint16
	if err := binary.Read(reader, binary.BigEndian, &result); err != nil {
		panic(err)
	}
	return result
}

func readInt32(reader io.Reader) int32 {
	var result int32
	if err := binary.Read(reader, binary.BigEndian, &result); err != nil {
		panic(err)
	}
	return result
}

func readUint32(reader io.Reader) uint32 {
	var result uint32
	if err := binary.Read(reader, binary.BigEndian, &result); err != nil {
		panic(err)
	}
	return result
}

func readInt64(reader io.Reader) int64 {
	var result int64
	if err := binary.Read(reader, binary.BigEndian, &result); err != nil {
		panic(err)
	}
	return result
}

func readUint64(reader io.Reader) uint64 {
	var result uint64
	if err := binary.Read(reader, binary.BigEndian, &result); err != nil {
		panic(err)
	}
	return result
}

func readFloat32(reader io.Reader) float32 {
	var result float32
	if err := binary.Read(reader, binary.BigEndian, &result); err != nil {
		panic(err)
	}
	return result
}

func readFloat64(reader io.Reader) float64 {
	var result float64
	if err := binary.Read(reader, binary.BigEndian, &result); err != nil {
		panic(err)
	}
	return result
}

func init() {

	FfiConverterBlockTransformerINSTANCE.register()
	FfiConverterCounterINSTANCE.register()
	FfiConverterGaugeINSTANCE.register()
	FfiConverterHistogramINSTANCE.register()
	FfiConverterLogCallbackINSTANCE.register()
	FfiConverterMergeOperatorINSTANCE.register()
	FfiConverterMetricsRecorderINSTANCE.register()
	FfiConverterPrefixExtractorINSTANCE.register()
	FfiConverterSegmentFilterINSTANCE.register()
	FfiConverterUpDownCounterINSTANCE.register()
	uniffiCheckChecksums()
}

func uniffiCheckChecksums() {
	// Get the bindings contract version from our ComponentInterface
	bindingsContractVersion := 30
	// Get the scaffolding contract version by calling the into the dylib
	scaffoldingContractVersion := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint32_t {
		return C.ffi_slatedb_uniffi_uniffi_contract_version()
	})
	if bindingsContractVersion != int(scaffoldingContractVersion) {
		// If this happens try cleaning and rebuilding your project
		panic("slatedb: UniFFI contract version mismatch")
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_func_init_logging()
		})
		if checksum != 43029 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_func_init_logging: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_admin_create_clone_builder_from_source()
		})
		if checksum != 20657 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_admin_create_clone_builder_from_source: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_admin_create_detached_checkpoint()
		})
		if checksum != 37184 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_admin_create_detached_checkpoint: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_admin_delete_checkpoint()
		})
		if checksum != 28193 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_admin_delete_checkpoint: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_admin_delete_db()
		})
		if checksum != 56610 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_admin_delete_db: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_admin_get_sequence_for_timestamp()
		})
		if checksum != 39670 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_admin_get_sequence_for_timestamp: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_admin_get_timestamp_for_sequence()
		})
		if checksum != 10449 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_admin_get_timestamp_for_sequence: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_admin_list_checkpoints()
		})
		if checksum != 43487 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_admin_list_checkpoints: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_admin_list_compactions()
		})
		if checksum != 9774 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_admin_list_compactions: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_admin_list_manifests()
		})
		if checksum != 13737 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_admin_list_manifests: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_admin_read_compaction()
		})
		if checksum != 50237 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_admin_read_compaction: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_admin_read_compactions()
		})
		if checksum != 53923 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_admin_read_compactions: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_admin_read_compactor_state_view()
		})
		if checksum != 22143 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_admin_read_compactor_state_view: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_admin_read_manifest()
		})
		if checksum != 1383 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_admin_read_manifest: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_admin_refresh_checkpoint()
		})
		if checksum != 42876 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_admin_refresh_checkpoint: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_admin_run_compaction_worker()
		})
		if checksum != 46277 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_admin_run_compaction_worker: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_admin_run_compactor()
		})
		if checksum != 52129 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_admin_run_compactor: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_admin_run_gc()
		})
		if checksum != 41658 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_admin_run_gc: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_admin_run_gc_once()
		})
		if checksum != 14634 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_admin_run_gc_once: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_admin_submit_compaction()
		})
		if checksum != 20337 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_admin_submit_compaction: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_blocktransformer_encode()
		})
		if checksum != 55862 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_blocktransformer_encode: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_blocktransformer_decode()
		})
		if checksum != 16013 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_blocktransformer_decode: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_adminbuilder_build()
		})
		if checksum != 46255 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_adminbuilder_build: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_adminbuilder_with_seed()
		})
		if checksum != 52226 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_adminbuilder_with_seed: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_adminbuilder_with_system_clock()
		})
		if checksum != 11928 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_adminbuilder_with_system_clock: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_adminbuilder_with_wal_object_store()
		})
		if checksum != 18899 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_adminbuilder_with_wal_object_store: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_clonebuilder_build()
		})
		if checksum != 62465 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_clonebuilder_build: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_clonebuilder_with_clone_path()
		})
		if checksum != 35576 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_clonebuilder_with_clone_path: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_clonebuilder_with_object_store()
		})
		if checksum != 52714 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_clonebuilder_with_object_store: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_clonebuilder_with_projection_range()
		})
		if checksum != 60945 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_clonebuilder_with_projection_range: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_clonebuilder_with_seed()
		})
		if checksum != 12852 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_clonebuilder_with_seed: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_clonebuilder_with_source()
		})
		if checksum != 12666 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_clonebuilder_with_source: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_clonebuilder_with_wal_object_store()
		})
		if checksum != 46735 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_clonebuilder_with_wal_object_store: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_dbbuilder_build()
		})
		if checksum != 18005 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_dbbuilder_build: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_dbbuilder_with_block_cache_policy()
		})
		if checksum != 18548 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_dbbuilder_with_block_cache_policy: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_dbbuilder_with_block_transformer()
		})
		if checksum != 57975 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_dbbuilder_with_block_transformer: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_dbbuilder_with_db_cache()
		})
		if checksum != 47822 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_dbbuilder_with_db_cache: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_dbbuilder_with_db_cache_disabled()
		})
		if checksum != 17477 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_dbbuilder_with_db_cache_disabled: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_dbbuilder_with_filter_policies()
		})
		if checksum != 9193 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_dbbuilder_with_filter_policies: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_dbbuilder_with_merge_operator()
		})
		if checksum != 5839 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_dbbuilder_with_merge_operator: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_dbbuilder_with_metrics_recorder()
		})
		if checksum != 18128 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_dbbuilder_with_metrics_recorder: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_dbbuilder_with_seed()
		})
		if checksum != 58796 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_dbbuilder_with_seed: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_dbbuilder_with_segment_extractor()
		})
		if checksum != 12566 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_dbbuilder_with_segment_extractor: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_dbbuilder_with_settings()
		})
		if checksum != 64263 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_dbbuilder_with_settings: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_dbbuilder_with_sst_block_size()
		})
		if checksum != 40009 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_dbbuilder_with_sst_block_size: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_dbbuilder_with_system_clock()
		})
		if checksum != 2584 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_dbbuilder_with_system_clock: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_dbbuilder_with_wal_object_store()
		})
		if checksum != 4790 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_dbbuilder_with_wal_object_store: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_dbreaderbuilder_build()
		})
		if checksum != 11741 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_dbreaderbuilder_build: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_dbreaderbuilder_with_block_transformer()
		})
		if checksum != 44011 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_dbreaderbuilder_with_block_transformer: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_dbreaderbuilder_with_db_cache()
		})
		if checksum != 34968 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_dbreaderbuilder_with_db_cache: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_dbreaderbuilder_with_db_cache_disabled()
		})
		if checksum != 43175 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_dbreaderbuilder_with_db_cache_disabled: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_dbreaderbuilder_with_filter_policies()
		})
		if checksum != 12871 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_dbreaderbuilder_with_filter_policies: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_dbreaderbuilder_with_merge_operator()
		})
		if checksum != 63455 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_dbreaderbuilder_with_merge_operator: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_dbreaderbuilder_with_metrics_recorder()
		})
		if checksum != 20032 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_dbreaderbuilder_with_metrics_recorder: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_dbreaderbuilder_with_options()
		})
		if checksum != 46155 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_dbreaderbuilder_with_options: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_dbreaderbuilder_with_reader_mode()
		})
		if checksum != 45455 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_dbreaderbuilder_with_reader_mode: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_dbreaderbuilder_with_segment_extractor()
		})
		if checksum != 2822 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_dbreaderbuilder_with_segment_extractor: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_dbreaderbuilder_with_system_clock()
		})
		if checksum != 15259 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_dbreaderbuilder_with_system_clock: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_dbreaderbuilder_with_wal_object_store()
		})
		if checksum != 2290 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_dbreaderbuilder_with_wal_object_store: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_cancellationtoken_cancel()
		})
		if checksum != 41759 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_cancellationtoken_cancel: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_cancellationtoken_is_cancelled()
		})
		if checksum != 63511 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_cancellationtoken_is_cancelled: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_systemclock_advance()
		})
		if checksum != 53270 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_systemclock_advance: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_systemclock_is_mock()
		})
		if checksum != 2441 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_systemclock_is_mock: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_systemclock_now_millis()
		})
		if checksum != 3506 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_systemclock_now_millis: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_systemclock_set()
		})
		if checksum != 60259 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_systemclock_set: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_db_begin()
		})
		if checksum != 38869 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_db_begin: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_db_delete()
		})
		if checksum != 29763 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_db_delete: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_db_delete_with_options()
		})
		if checksum != 47162 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_db_delete_with_options: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_db_evict_cached_sst()
		})
		if checksum != 27129 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_db_evict_cached_sst: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_db_flush()
		})
		if checksum != 42157 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_db_flush: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_db_flush_cache_to_disk()
		})
		if checksum != 18947 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_db_flush_cache_to_disk: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_db_flush_with_options()
		})
		if checksum != 27835 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_db_flush_with_options: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_db_get()
		})
		if checksum != 39474 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_db_get: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_db_get_key_value()
		})
		if checksum != 35423 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_db_get_key_value: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_db_get_key_value_with_options()
		})
		if checksum != 6898 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_db_get_key_value_with_options: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_db_get_with_options()
		})
		if checksum != 20708 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_db_get_with_options: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_db_merge()
		})
		if checksum != 37097 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_db_merge: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_db_merge_with_options()
		})
		if checksum != 37495 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_db_merge_with_options: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_db_put()
		})
		if checksum != 17079 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_db_put: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_db_put_with_options()
		})
		if checksum != 12036 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_db_put_with_options: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_db_scan()
		})
		if checksum != 60557 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_db_scan: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_db_scan_prefix()
		})
		if checksum != 23945 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_db_scan_prefix: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_db_scan_prefix_with_options()
		})
		if checksum != 8173 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_db_scan_prefix_with_options: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_db_scan_with_options()
		})
		if checksum != 63326 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_db_scan_with_options: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_db_shutdown()
		})
		if checksum != 3032 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_db_shutdown: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_db_shutdown_with_options()
		})
		if checksum != 54951 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_db_shutdown_with_options: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_db_snapshot()
		})
		if checksum != 53137 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_db_snapshot: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_db_status()
		})
		if checksum != 51988 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_db_status: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_db_subscribe()
		})
		if checksum != 46380 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_db_subscribe: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_db_warm_sst()
		})
		if checksum != 54684 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_db_warm_sst: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_db_write()
		})
		if checksum != 63711 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_db_write: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_db_write_with_options()
		})
		if checksum != 36986 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_db_write_with_options: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_dbcache_shutdown()
		})
		if checksum != 17353 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_dbcache_shutdown: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_dbreader_evict_cached_sst()
		})
		if checksum != 58617 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_dbreader_evict_cached_sst: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_dbreader_flush_cache_to_disk()
		})
		if checksum != 25448 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_dbreader_flush_cache_to_disk: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_dbreader_get()
		})
		if checksum != 53337 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_dbreader_get: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_dbreader_get_key_value()
		})
		if checksum != 12260 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_dbreader_get_key_value: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_dbreader_get_key_value_with_options()
		})
		if checksum != 19895 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_dbreader_get_key_value_with_options: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_dbreader_get_with_options()
		})
		if checksum != 22247 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_dbreader_get_with_options: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_dbreader_scan()
		})
		if checksum != 19340 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_dbreader_scan: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_dbreader_scan_prefix()
		})
		if checksum != 16399 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_dbreader_scan_prefix: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_dbreader_scan_prefix_with_options()
		})
		if checksum != 35795 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_dbreader_scan_prefix_with_options: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_dbreader_scan_with_options()
		})
		if checksum != 27137 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_dbreader_scan_with_options: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_dbreader_shutdown()
		})
		if checksum != 34395 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_dbreader_shutdown: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_dbreader_status()
		})
		if checksum != 4488 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_dbreader_status: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_dbreader_subscribe()
		})
		if checksum != 15162 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_dbreader_subscribe: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_dbreader_warm_sst()
		})
		if checksum != 4708 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_dbreader_warm_sst: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_dbsnapshot_get()
		})
		if checksum != 52436 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_dbsnapshot_get: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_dbsnapshot_get_key_value()
		})
		if checksum != 58808 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_dbsnapshot_get_key_value: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_dbsnapshot_get_key_value_with_options()
		})
		if checksum != 21706 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_dbsnapshot_get_key_value_with_options: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_dbsnapshot_get_with_options()
		})
		if checksum != 58422 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_dbsnapshot_get_with_options: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_dbsnapshot_scan()
		})
		if checksum != 5467 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_dbsnapshot_scan: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_dbsnapshot_scan_prefix()
		})
		if checksum != 55324 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_dbsnapshot_scan_prefix: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_dbsnapshot_scan_prefix_with_options()
		})
		if checksum != 38325 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_dbsnapshot_scan_prefix_with_options: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_dbsnapshot_scan_with_options()
		})
		if checksum != 63293 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_dbsnapshot_scan_with_options: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_dbstatussubscription_status()
		})
		if checksum != 62016 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_dbstatussubscription_status: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_dbstatussubscription_wait_for_change()
		})
		if checksum != 43939 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_dbstatussubscription_wait_for_change: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_dbtransaction_commit()
		})
		if checksum != 56426 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_dbtransaction_commit: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_dbtransaction_commit_with_options()
		})
		if checksum != 5743 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_dbtransaction_commit_with_options: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_dbtransaction_delete()
		})
		if checksum != 7933 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_dbtransaction_delete: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_dbtransaction_get()
		})
		if checksum != 4279 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_dbtransaction_get: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_dbtransaction_get_key_value()
		})
		if checksum != 51665 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_dbtransaction_get_key_value: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_dbtransaction_get_key_value_with_options()
		})
		if checksum != 61936 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_dbtransaction_get_key_value_with_options: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_dbtransaction_get_with_options()
		})
		if checksum != 30800 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_dbtransaction_get_with_options: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_dbtransaction_id()
		})
		if checksum != 33247 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_dbtransaction_id: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_dbtransaction_mark_read()
		})
		if checksum != 33456 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_dbtransaction_mark_read: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_dbtransaction_merge()
		})
		if checksum != 16664 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_dbtransaction_merge: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_dbtransaction_merge_with_options()
		})
		if checksum != 17753 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_dbtransaction_merge_with_options: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_dbtransaction_put()
		})
		if checksum != 56350 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_dbtransaction_put: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_dbtransaction_put_with_options()
		})
		if checksum != 37260 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_dbtransaction_put_with_options: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_dbtransaction_rollback()
		})
		if checksum != 25213 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_dbtransaction_rollback: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_dbtransaction_scan()
		})
		if checksum != 2520 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_dbtransaction_scan: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_dbtransaction_scan_prefix()
		})
		if checksum != 25663 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_dbtransaction_scan_prefix: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_dbtransaction_scan_prefix_with_options()
		})
		if checksum != 2853 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_dbtransaction_scan_prefix_with_options: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_dbtransaction_scan_with_options()
		})
		if checksum != 5569 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_dbtransaction_scan_with_options: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_dbtransaction_seqnum()
		})
		if checksum != 63575 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_dbtransaction_seqnum: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_dbtransaction_unmark_write()
		})
		if checksum != 16990 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_dbtransaction_unmark_write: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_filterpolicy_name()
		})
		if checksum != 39457 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_filterpolicy_name: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_prefixextractor_name()
		})
		if checksum != 14936 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_prefixextractor_name: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_prefixextractor_prefix_len()
		})
		if checksum != 8228 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_prefixextractor_prefix_len: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_dbiterator_next()
		})
		if checksum != 1225 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_dbiterator_next: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_dbiterator_next_batch()
		})
		if checksum != 61234 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_dbiterator_next_batch: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_dbiterator_seek()
		})
		if checksum != 61052 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_dbiterator_seek: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_logcallback_log()
		})
		if checksum != 36316 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_logcallback_log: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_mergeoperator_merge()
		})
		if checksum != 48409 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_mergeoperator_merge: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_counter_increment()
		})
		if checksum != 45426 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_counter_increment: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_defaultmetricsrecorder_metric_by_name_and_labels()
		})
		if checksum != 45073 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_defaultmetricsrecorder_metric_by_name_and_labels: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_defaultmetricsrecorder_metrics_by_name()
		})
		if checksum != 7602 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_defaultmetricsrecorder_metrics_by_name: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_defaultmetricsrecorder_register_counter()
		})
		if checksum != 33496 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_defaultmetricsrecorder_register_counter: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_defaultmetricsrecorder_register_gauge()
		})
		if checksum != 11200 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_defaultmetricsrecorder_register_gauge: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_defaultmetricsrecorder_register_histogram()
		})
		if checksum != 43433 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_defaultmetricsrecorder_register_histogram: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_defaultmetricsrecorder_register_up_down_counter()
		})
		if checksum != 23894 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_defaultmetricsrecorder_register_up_down_counter: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_defaultmetricsrecorder_snapshot()
		})
		if checksum != 39221 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_defaultmetricsrecorder_snapshot: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_gauge_set()
		})
		if checksum != 19642 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_gauge_set: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_histogram_record()
		})
		if checksum != 17863 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_histogram_record: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_metricsrecorder_register_counter()
		})
		if checksum != 39547 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_metricsrecorder_register_counter: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_metricsrecorder_register_gauge()
		})
		if checksum != 50645 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_metricsrecorder_register_gauge: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_metricsrecorder_register_up_down_counter()
		})
		if checksum != 5890 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_metricsrecorder_register_up_down_counter: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_metricsrecorder_register_histogram()
		})
		if checksum != 20670 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_metricsrecorder_register_histogram: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_updowncounter_increment()
		})
		if checksum != 34440 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_updowncounter_increment: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_objectstorebuilder_build()
		})
		if checksum != 43358 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_objectstorebuilder_build: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_objectstorebuilder_with_config()
		})
		if checksum != 61356 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_objectstorebuilder_with_config: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_objectstorebuilder_with_url()
		})
		if checksum != 18609 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_objectstorebuilder_with_url: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_objectstoremirrorbuilder_build()
		})
		if checksum != 57296 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_objectstoremirrorbuilder_build: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_objectstoremirrorbuilder_with_compactions_poll_interval_ms()
		})
		if checksum != 4026 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_objectstoremirrorbuilder_with_compactions_poll_interval_ms: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_objectstoremirrorbuilder_with_download_concurrency()
		})
		if checksum != 45688 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_objectstoremirrorbuilder_with_download_concurrency: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_objectstoremirrorbuilder_with_max_retries()
		})
		if checksum != 23222 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_objectstoremirrorbuilder_with_max_retries: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_objectstoremirrorbuilder_with_remote_scan_interval_ms()
		})
		if checksum != 61264 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_objectstoremirrorbuilder_with_remote_scan_interval_ms: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_objectstoremirrorbuilder_with_segment_filter()
		})
		if checksum != 32830 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_objectstoremirrorbuilder_with_segment_filter: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_objectstoremirrorbuilder_with_system_clock()
		})
		if checksum != 48371 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_objectstoremirrorbuilder_with_system_clock: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_segmentfilter_should_mirror()
		})
		if checksum != 28417 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_segmentfilter_should_mirror: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_settings_set()
		})
		if checksum != 6264 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_settings_set: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_settings_to_json_string()
		})
		if checksum != 8458 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_settings_to_json_string: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_slatedbwaliterator_next()
		})
		if checksum != 46461 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_slatedbwaliterator_next: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_slatedbwalreader_iterator()
		})
		if checksum != 10327 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_slatedbwalreader_iterator: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_slatedbwalreader_last_wal_file_id()
		})
		if checksum != 40190 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_slatedbwalreader_last_wal_file_id: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_writebatch_delete()
		})
		if checksum != 58549 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_writebatch_delete: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_writebatch_extend()
		})
		if checksum != 14172 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_writebatch_extend: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_writebatch_merge()
		})
		if checksum != 62067 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_writebatch_merge: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_writebatch_merge_with_options()
		})
		if checksum != 24696 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_writebatch_merge_with_options: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_writebatch_put()
		})
		if checksum != 48246 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_writebatch_put: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_writebatch_put_with_options()
		})
		if checksum != 31177 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_writebatch_put_with_options: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_writehandle_await_durable()
		})
		if checksum != 2953 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_writehandle_await_durable: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_writehandle_create_ts()
		})
		if checksum != 16841 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_writehandle_create_ts: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_method_writehandle_seqnum()
		})
		if checksum != 19654 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_method_writehandle_seqnum: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_constructor_adminbuilder_new()
		})
		if checksum != 41354 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_constructor_adminbuilder_new: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_constructor_dbbuilder_new()
		})
		if checksum != 60260 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_constructor_dbbuilder_new: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_constructor_dbreaderbuilder_new()
		})
		if checksum != 20397 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_constructor_dbreaderbuilder_new: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_constructor_cancellationtoken_new()
		})
		if checksum != 40185 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_constructor_cancellationtoken_new: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_constructor_systemclock_default_clock()
		})
		if checksum != 17122 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_constructor_systemclock_default_clock: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_constructor_systemclock_mock()
		})
		if checksum != 18253 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_constructor_systemclock_mock: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_constructor_dbcache_new_foyer_cache()
		})
		if checksum != 16480 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_constructor_dbcache_new_foyer_cache: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_constructor_dbcache_new_foyer_hybrid_cache()
		})
		if checksum != 64900 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_constructor_dbcache_new_foyer_hybrid_cache: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_constructor_dbcache_new_moka_cache()
		})
		if checksum != 35589 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_constructor_dbcache_new_moka_cache: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_constructor_dbcache_new_split_cache()
		})
		if checksum != 44755 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_constructor_dbcache_new_split_cache: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_constructor_filterpolicy_bloom()
		})
		if checksum != 6011 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_constructor_filterpolicy_bloom: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_constructor_filterpolicy_bloom_with_options()
		})
		if checksum != 47045 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_constructor_filterpolicy_bloom_with_options: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_constructor_defaultmetricsrecorder_new()
		})
		if checksum != 31165 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_constructor_defaultmetricsrecorder_new: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_constructor_objectstore_from_env()
		})
		if checksum != 61956 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_constructor_objectstore_from_env: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_constructor_objectstore_resolve()
		})
		if checksum != 17196 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_constructor_objectstore_resolve: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_constructor_objectstore_resolve_with_options()
		})
		if checksum != 20386 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_constructor_objectstore_resolve_with_options: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_constructor_objectstorebuilder_from_env()
		})
		if checksum != 25402 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_constructor_objectstorebuilder_from_env: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_constructor_objectstorebuilder_from_url()
		})
		if checksum != 61831 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_constructor_objectstorebuilder_from_url: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_constructor_objectstorebuilder_new()
		})
		if checksum != 39759 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_constructor_objectstorebuilder_new: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_constructor_objectstoremirrorbuilder_new()
		})
		if checksum != 51934 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_constructor_objectstoremirrorbuilder_new: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_constructor_settings_default()
		})
		if checksum != 64704 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_constructor_settings_default: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_constructor_settings_from_env()
		})
		if checksum != 28170 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_constructor_settings_from_env: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_constructor_settings_from_env_with_default()
		})
		if checksum != 3189 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_constructor_settings_from_env_with_default: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_constructor_settings_from_file()
		})
		if checksum != 38462 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_constructor_settings_from_file: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_constructor_settings_from_json_string()
		})
		if checksum != 38360 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_constructor_settings_from_json_string: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_constructor_settings_load()
		})
		if checksum != 7949 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_constructor_settings_load: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_constructor_slatedbwalreader_new()
		})
		if checksum != 59531 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_constructor_slatedbwalreader_new: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_constructor_slatedbwalreader_with_options()
		})
		if checksum != 41949 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_constructor_slatedbwalreader_with_options: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_constructor_slatedbwalreader_with_wal_object_store()
		})
		if checksum != 35831 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_constructor_slatedbwalreader_with_wal_object_store: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_constructor_slatedbwalreader_with_wal_object_store_and_options()
		})
		if checksum != 28081 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_constructor_slatedbwalreader_with_wal_object_store_and_options: UniFFI API checksum mismatch")
		}
	}
	{
		checksum := rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint16_t {
			return C.uniffi_slatedb_uniffi_checksum_constructor_writebatch_new()
		})
		if checksum != 2056 {
			// If this happens try cleaning and rebuilding your project
			panic("slatedb: uniffi_slatedb_uniffi_checksum_constructor_writebatch_new: UniFFI API checksum mismatch")
		}
	}
}

type FfiConverterUint32 struct{}

var FfiConverterUint32INSTANCE = FfiConverterUint32{}

func (FfiConverterUint32) Lower(value uint32) C.uint32_t {
	return C.uint32_t(value)
}

func (FfiConverterUint32) Write(writer io.Writer, value uint32) {
	writeUint32(writer, value)
}

func (FfiConverterUint32) Lift(value C.uint32_t) uint32 {
	return uint32(value)
}

func (FfiConverterUint32) Read(reader io.Reader) uint32 {
	return readUint32(reader)
}

type FfiDestroyerUint32 struct{}

func (FfiDestroyerUint32) Destroy(_ uint32) {}

type FfiConverterUint64 struct{}

var FfiConverterUint64INSTANCE = FfiConverterUint64{}

func (FfiConverterUint64) Lower(value uint64) C.uint64_t {
	return C.uint64_t(value)
}

func (FfiConverterUint64) Write(writer io.Writer, value uint64) {
	writeUint64(writer, value)
}

func (FfiConverterUint64) Lift(value C.uint64_t) uint64 {
	return uint64(value)
}

func (FfiConverterUint64) Read(reader io.Reader) uint64 {
	return readUint64(reader)
}

type FfiDestroyerUint64 struct{}

func (FfiDestroyerUint64) Destroy(_ uint64) {}

type FfiConverterInt64 struct{}

var FfiConverterInt64INSTANCE = FfiConverterInt64{}

func (FfiConverterInt64) Lower(value int64) C.int64_t {
	return C.int64_t(value)
}

func (FfiConverterInt64) Write(writer io.Writer, value int64) {
	writeInt64(writer, value)
}

func (FfiConverterInt64) Lift(value C.int64_t) int64 {
	return int64(value)
}

func (FfiConverterInt64) Read(reader io.Reader) int64 {
	return readInt64(reader)
}

type FfiDestroyerInt64 struct{}

func (FfiDestroyerInt64) Destroy(_ int64) {}

type FfiConverterFloat64 struct{}

var FfiConverterFloat64INSTANCE = FfiConverterFloat64{}

func (FfiConverterFloat64) Lower(value float64) C.double {
	return C.double(value)
}

func (FfiConverterFloat64) Write(writer io.Writer, value float64) {
	writeFloat64(writer, value)
}

func (FfiConverterFloat64) Lift(value C.double) float64 {
	return float64(value)
}

func (FfiConverterFloat64) Read(reader io.Reader) float64 {
	return readFloat64(reader)
}

type FfiDestroyerFloat64 struct{}

func (FfiDestroyerFloat64) Destroy(_ float64) {}

type FfiConverterBool struct{}

var FfiConverterBoolINSTANCE = FfiConverterBool{}

func (FfiConverterBool) Lower(value bool) C.int8_t {
	if value {
		return C.int8_t(1)
	}
	return C.int8_t(0)
}

func (FfiConverterBool) Write(writer io.Writer, value bool) {
	if value {
		writeInt8(writer, 1)
	} else {
		writeInt8(writer, 0)
	}
}

func (FfiConverterBool) Lift(value C.int8_t) bool {
	return value != 0
}

func (FfiConverterBool) Read(reader io.Reader) bool {
	return readInt8(reader) != 0
}

type FfiDestroyerBool struct{}

func (FfiDestroyerBool) Destroy(_ bool) {}

type FfiConverterString struct{}

var FfiConverterStringINSTANCE = FfiConverterString{}

func (FfiConverterString) Lift(rb RustBufferI) string {
	defer rb.Free()
	reader := rb.AsReader()
	b, err := io.ReadAll(reader)
	if err != nil {
		panic(fmt.Errorf("reading reader: %w", err))
	}
	return string(b)
}

func (FfiConverterString) Read(reader io.Reader) string {
	length := readInt32(reader)
	buffer := make([]byte, length)
	read_length, err := reader.Read(buffer)
	if err != nil && err != io.EOF {
		panic(err)
	}
	if read_length != int(length) {
		panic(fmt.Errorf("bad read length when reading string, expected %d, read %d", length, read_length))
	}
	return string(buffer)
}

func (FfiConverterString) Lower(value string) C.RustBuffer {
	return stringToRustBuffer(value)
}

func (c FfiConverterString) LowerExternal(value string) ExternalCRustBuffer {
	return RustBufferFromC(stringToRustBuffer(value))
}

func (FfiConverterString) Write(writer io.Writer, value string) {
	if len(value) > math.MaxInt32 {
		panic("String is too large to fit into Int32")
	}

	writeInt32(writer, int32(len(value)))
	write_length, err := io.WriteString(writer, value)
	if err != nil {
		panic(err)
	}
	if write_length != len(value) {
		panic(fmt.Errorf("bad write length when writing string, expected %d, written %d", len(value), write_length))
	}
}

type FfiDestroyerString struct{}

func (FfiDestroyerString) Destroy(_ string) {}

type FfiConverterBytes struct{}

var FfiConverterBytesINSTANCE = FfiConverterBytes{}

func (c FfiConverterBytes) Lower(value []byte) C.RustBuffer {
	return LowerIntoRustBuffer[[]byte](c, value)
}

func (c FfiConverterBytes) LowerExternal(value []byte) ExternalCRustBuffer {
	return RustBufferFromC(c.Lower(value))
}

func (c FfiConverterBytes) Write(writer io.Writer, value []byte) {
	if len(value) > math.MaxInt32 {
		panic("[]byte is too large to fit into Int32")
	}

	writeInt32(writer, int32(len(value)))
	write_length, err := writer.Write(value)
	if err != nil {
		panic(err)
	}
	if write_length != len(value) {
		panic(fmt.Errorf("bad write length when writing []byte, expected %d, written %d", len(value), write_length))
	}
}

func (c FfiConverterBytes) Lift(rb RustBufferI) []byte {
	return LiftFromRustBuffer[[]byte](c, rb)
}

func (c FfiConverterBytes) Read(reader io.Reader) []byte {
	length := readInt32(reader)
	buffer := make([]byte, length)
	read_length, err := reader.Read(buffer)
	if err != nil && err != io.EOF {
		panic(err)
	}
	if read_length != int(length) {
		panic(fmt.Errorf("bad read length when reading []byte, expected %d, read %d", length, read_length))
	}
	return buffer
}

type FfiDestroyerBytes struct{}

func (FfiDestroyerBytes) Destroy(_ []byte) {}

// Below is an implementation of synchronization requirements outlined in the link.
// https://github.com/mozilla/uniffi-rs/blob/0dc031132d9493ca812c3af6e7dd60ad2ea95bf0/uniffi_bindgen/src/bindings/kotlin/templates/ObjectRuntime.kt#L31

type FfiObject struct {
	handle        C.uint64_t
	callCounter   atomic.Int64
	cloneFunction func(C.uint64_t, *C.RustCallStatus) C.uint64_t
	freeFunction  func(C.uint64_t, *C.RustCallStatus)
	destroyed     atomic.Bool
}

func newFfiObject(
	handle C.uint64_t,
	cloneFunction func(C.uint64_t, *C.RustCallStatus) C.uint64_t,
	freeFunction func(C.uint64_t, *C.RustCallStatus),
) FfiObject {
	return FfiObject{
		handle:        handle,
		cloneFunction: cloneFunction,
		freeFunction:  freeFunction,
	}
}

func (ffiObject *FfiObject) incrementPointer(debugName string) C.uint64_t {
	for {
		counter := ffiObject.callCounter.Load()
		if counter <= -1 {
			panic(fmt.Errorf("%v object has already been destroyed", debugName))
		}
		if counter == math.MaxInt64 {
			panic(fmt.Errorf("%v object call counter would overflow", debugName))
		}
		if ffiObject.callCounter.CompareAndSwap(counter, counter+1) {
			break
		}
	}

	return rustCall(func(status *C.RustCallStatus) C.uint64_t {
		return ffiObject.cloneFunction(ffiObject.handle, status)
	})
}

func (ffiObject *FfiObject) decrementPointer() {
	if ffiObject.callCounter.Add(-1) == -1 {
		ffiObject.freeRustArcPtr()
	}
}

func (ffiObject *FfiObject) destroy() {
	if ffiObject.destroyed.CompareAndSwap(false, true) {
		if ffiObject.callCounter.Add(-1) == -1 {
			ffiObject.freeRustArcPtr()
		}
	}
}

func (ffiObject *FfiObject) freeRustArcPtr() {
	if ffiObject.handle == 0 {
		return
	}
	rustCall(func(status *C.RustCallStatus) int32 {
		ffiObject.freeFunction(ffiObject.handle, status)
		return 0
	})
}

// Administrative read/query handle for SlateDB.
type AdminInterface interface {
	CreateCloneBuilderFromSource(source CloneSourceSpec) (*CloneBuilder, error)
	// Creates a checkpoint of the db stored in the object store at the specified path using the
	// provided options.
	CreateDetachedCheckpoint(options CheckpointOptions) (CheckpointCreateResult, error)
	// Deletes the checkpoint with the specified id.
	DeleteCheckpoint(id string) error
	// Deletes the database: releases the checkpoints it pinned in the
	// databases it was cloned from, then removes every object under its path.
	//
	// With `confirm` false nothing is deleted and the paths that would be are
	// returned. With `confirm` true the deleted paths are returned. A path that
	// holds objects but no SlateDB manifest is refused. Idempotent.
	DeleteDb(confirm bool) ([]string, error)
	// Looks up a sequence number for the provided Unix UTC timestamp seconds.
	GetSequenceForTimestamp(timestampSecs int64, roundUp bool) (*uint64, error)
	// Looks up a timestamp for the provided sequence number.
	GetTimestampForSequence(seq uint64, roundUp bool) (*int64, error)
	// Lists checkpoints, optionally filtering by exact name.
	ListCheckpoints(nameFilter *string) ([]Checkpoint, error)
	// Lists compactions files inside the half-open ID range `[from, to)`.
	ListCompactions(from *uint64, to *uint64) ([]VersionedCompactions, error)
	// Lists manifests inside the half-open ID range `[from, to)`.
	ListManifests(from *uint64, to *uint64) ([]VersionedManifest, error)
	// Reads a compaction by ULID string from a specific or latest compactions file.
	ReadCompaction(compactionId string, compactionsId *uint64) (*Compaction, error)
	// Reads a specific compactions file by ID, or the latest when `id` is `None`.
	ReadCompactions(id *uint64) (*VersionedCompactions, error)
	// Reads the latest compactor state view.
	ReadCompactorStateView() (CompactorStateView, error)
	// Reads a specific manifest by ID, or the latest when `id` is `None`.
	ReadManifest(id *uint64) (*VersionedManifest, error)
	// Refresh the lifetime of an existing checkpoint.
	RefreshCheckpoint(id string, lifetimeMs *uint64) error
	// Runs a standalone compaction worker in the foreground until
	// `cancellation_token` is cancelled, then shuts it down and returns.
	//
	// When `options` is `None`, SlateDB's default worker options are used.
	RunCompactionWorker(cancellationToken *CancellationToken, options *CompactionWorkerOptions) error
	// Runs the compactor in the foreground until `cancellation_token` is
	// cancelled, then shuts it down and returns.
	//
	// When `options` is `None`, SlateDB's default compactor options are used,
	// which embed a compaction worker. A deployment whose workers are
	// separate processes passes options with `worker` unset.
	RunCompactor(cancellationToken *CancellationToken, options *CompactorOptions) error
	// Runs the garbage collector in the foreground until `cancellation_token`
	// is cancelled, then shuts it down and returns.
	//
	// When `options` is `None`, SlateDB's default garbage collector options are used.
	RunGc(cancellationToken *CancellationToken, options *GarbageCollectorOptions) error
	// Runs the garbage collector once with the provided options.
	//
	// When `options` is `None`, SlateDB's default garbage collector options are used.
	RunGcOnce(options *GarbageCollectorOptions) error
	// Generate a compaction from a spec and submit it.
	//
	// ## Returns
	// - `Ok(Compaction)`: The submitted compaction.
	// - `Err`: If there was an error during submission or reading the submitted compaction.
	SubmitCompaction(spec CompactionSpec) (Compaction, error)
}

// Administrative read/query handle for SlateDB.
type Admin struct {
	ffiObject FfiObject
}

func (_self *Admin) CreateCloneBuilderFromSource(source CloneSourceSpec) (*CloneBuilder, error) {
	_pointer := _self.ffiObject.incrementPointer("*Admin")
	defer _self.ffiObject.decrementPointer()
	_uniffiRV, _uniffiErr := rustCallWithError[*Error](FfiConverterError{}, func(_uniffiStatus *C.RustCallStatus) C.uint64_t {
		return C.uniffi_slatedb_uniffi_fn_method_admin_create_clone_builder_from_source(
			_pointer, FfiConverterCloneSourceSpecINSTANCE.Lower(source), _uniffiStatus)
	})
	if _uniffiErr != nil {
		var _uniffiDefaultValue *CloneBuilder
		return _uniffiDefaultValue, _uniffiErr
	} else {
		return FfiConverterCloneBuilderINSTANCE.Lift(_uniffiRV), nil
	}
}

// Creates a checkpoint of the db stored in the object store at the specified path using the
// provided options.
func (_self *Admin) CreateDetachedCheckpoint(options CheckpointOptions) (CheckpointCreateResult, error) {
	_pointer := _self.ffiObject.incrementPointer("*Admin")
	defer _self.ffiObject.decrementPointer()
	res, err := uniffiRustCallAsync[*Error](
		FfiConverterErrorINSTANCE,
		// completeFn
		func(handle C.uint64_t, status *C.RustCallStatus) RustBufferI {
			res := C.ffi_slatedb_uniffi_rust_future_complete_rust_buffer(handle, status)
			return GoRustBuffer{
				inner: res,
			}
		},
		// liftFn
		func(ffi RustBufferI) CheckpointCreateResult {
			return FfiConverterCheckpointCreateResultINSTANCE.Lift(ffi)
		},
		C.uniffi_slatedb_uniffi_fn_method_admin_create_detached_checkpoint(
			_pointer, FfiConverterCheckpointOptionsINSTANCE.Lower(options)),
		// pollFn
		func(handle C.uint64_t, continuation C.UniffiRustFutureContinuationCallback, data C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_poll_rust_buffer(handle, continuation, data)
		},
		// freeFn
		func(handle C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_free_rust_buffer(handle)
		},
	)

	if err == nil {
		return res, nil
	}

	return res, err
}

// Deletes the checkpoint with the specified id.
func (_self *Admin) DeleteCheckpoint(id string) error {
	_pointer := _self.ffiObject.incrementPointer("*Admin")
	defer _self.ffiObject.decrementPointer()
	_, err := uniffiRustCallAsync[*Error](
		FfiConverterErrorINSTANCE,
		// completeFn
		func(handle C.uint64_t, status *C.RustCallStatus) struct{} {
			C.ffi_slatedb_uniffi_rust_future_complete_void(handle, status)
			return struct{}{}
		},
		// liftFn
		func(_ struct{}) struct{} { return struct{}{} },
		C.uniffi_slatedb_uniffi_fn_method_admin_delete_checkpoint(
			_pointer, FfiConverterStringINSTANCE.Lower(id)),
		// pollFn
		func(handle C.uint64_t, continuation C.UniffiRustFutureContinuationCallback, data C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_poll_void(handle, continuation, data)
		},
		// freeFn
		func(handle C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_free_void(handle)
		},
	)

	if err == nil {
		return nil
	}

	return err
}

// Deletes the database: releases the checkpoints it pinned in the
// databases it was cloned from, then removes every object under its path.
//
// With `confirm` false nothing is deleted and the paths that would be are
// returned. With `confirm` true the deleted paths are returned. A path that
// holds objects but no SlateDB manifest is refused. Idempotent.
func (_self *Admin) DeleteDb(confirm bool) ([]string, error) {
	_pointer := _self.ffiObject.incrementPointer("*Admin")
	defer _self.ffiObject.decrementPointer()
	res, err := uniffiRustCallAsync[*Error](
		FfiConverterErrorINSTANCE,
		// completeFn
		func(handle C.uint64_t, status *C.RustCallStatus) RustBufferI {
			res := C.ffi_slatedb_uniffi_rust_future_complete_rust_buffer(handle, status)
			return GoRustBuffer{
				inner: res,
			}
		},
		// liftFn
		func(ffi RustBufferI) []string {
			return FfiConverterSequenceStringINSTANCE.Lift(ffi)
		},
		C.uniffi_slatedb_uniffi_fn_method_admin_delete_db(
			_pointer, FfiConverterBoolINSTANCE.Lower(confirm)),
		// pollFn
		func(handle C.uint64_t, continuation C.UniffiRustFutureContinuationCallback, data C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_poll_rust_buffer(handle, continuation, data)
		},
		// freeFn
		func(handle C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_free_rust_buffer(handle)
		},
	)

	if err == nil {
		return res, nil
	}

	return res, err
}

// Looks up a sequence number for the provided Unix UTC timestamp seconds.
func (_self *Admin) GetSequenceForTimestamp(timestampSecs int64, roundUp bool) (*uint64, error) {
	_pointer := _self.ffiObject.incrementPointer("*Admin")
	defer _self.ffiObject.decrementPointer()
	res, err := uniffiRustCallAsync[*Error](
		FfiConverterErrorINSTANCE,
		// completeFn
		func(handle C.uint64_t, status *C.RustCallStatus) RustBufferI {
			res := C.ffi_slatedb_uniffi_rust_future_complete_rust_buffer(handle, status)
			return GoRustBuffer{
				inner: res,
			}
		},
		// liftFn
		func(ffi RustBufferI) *uint64 {
			return FfiConverterOptionalUint64INSTANCE.Lift(ffi)
		},
		C.uniffi_slatedb_uniffi_fn_method_admin_get_sequence_for_timestamp(
			_pointer, FfiConverterInt64INSTANCE.Lower(timestampSecs), FfiConverterBoolINSTANCE.Lower(roundUp)),
		// pollFn
		func(handle C.uint64_t, continuation C.UniffiRustFutureContinuationCallback, data C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_poll_rust_buffer(handle, continuation, data)
		},
		// freeFn
		func(handle C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_free_rust_buffer(handle)
		},
	)

	if err == nil {
		return res, nil
	}

	return res, err
}

// Looks up a timestamp for the provided sequence number.
func (_self *Admin) GetTimestampForSequence(seq uint64, roundUp bool) (*int64, error) {
	_pointer := _self.ffiObject.incrementPointer("*Admin")
	defer _self.ffiObject.decrementPointer()
	res, err := uniffiRustCallAsync[*Error](
		FfiConverterErrorINSTANCE,
		// completeFn
		func(handle C.uint64_t, status *C.RustCallStatus) RustBufferI {
			res := C.ffi_slatedb_uniffi_rust_future_complete_rust_buffer(handle, status)
			return GoRustBuffer{
				inner: res,
			}
		},
		// liftFn
		func(ffi RustBufferI) *int64 {
			return FfiConverterOptionalInt64INSTANCE.Lift(ffi)
		},
		C.uniffi_slatedb_uniffi_fn_method_admin_get_timestamp_for_sequence(
			_pointer, FfiConverterUint64INSTANCE.Lower(seq), FfiConverterBoolINSTANCE.Lower(roundUp)),
		// pollFn
		func(handle C.uint64_t, continuation C.UniffiRustFutureContinuationCallback, data C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_poll_rust_buffer(handle, continuation, data)
		},
		// freeFn
		func(handle C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_free_rust_buffer(handle)
		},
	)

	if err == nil {
		return res, nil
	}

	return res, err
}

// Lists checkpoints, optionally filtering by exact name.
func (_self *Admin) ListCheckpoints(nameFilter *string) ([]Checkpoint, error) {
	_pointer := _self.ffiObject.incrementPointer("*Admin")
	defer _self.ffiObject.decrementPointer()
	res, err := uniffiRustCallAsync[*Error](
		FfiConverterErrorINSTANCE,
		// completeFn
		func(handle C.uint64_t, status *C.RustCallStatus) RustBufferI {
			res := C.ffi_slatedb_uniffi_rust_future_complete_rust_buffer(handle, status)
			return GoRustBuffer{
				inner: res,
			}
		},
		// liftFn
		func(ffi RustBufferI) []Checkpoint {
			return FfiConverterSequenceCheckpointINSTANCE.Lift(ffi)
		},
		C.uniffi_slatedb_uniffi_fn_method_admin_list_checkpoints(
			_pointer, FfiConverterOptionalStringINSTANCE.Lower(nameFilter)),
		// pollFn
		func(handle C.uint64_t, continuation C.UniffiRustFutureContinuationCallback, data C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_poll_rust_buffer(handle, continuation, data)
		},
		// freeFn
		func(handle C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_free_rust_buffer(handle)
		},
	)

	if err == nil {
		return res, nil
	}

	return res, err
}

// Lists compactions files inside the half-open ID range `[from, to)`.
func (_self *Admin) ListCompactions(from *uint64, to *uint64) ([]VersionedCompactions, error) {
	_pointer := _self.ffiObject.incrementPointer("*Admin")
	defer _self.ffiObject.decrementPointer()
	res, err := uniffiRustCallAsync[*Error](
		FfiConverterErrorINSTANCE,
		// completeFn
		func(handle C.uint64_t, status *C.RustCallStatus) RustBufferI {
			res := C.ffi_slatedb_uniffi_rust_future_complete_rust_buffer(handle, status)
			return GoRustBuffer{
				inner: res,
			}
		},
		// liftFn
		func(ffi RustBufferI) []VersionedCompactions {
			return FfiConverterSequenceVersionedCompactionsINSTANCE.Lift(ffi)
		},
		C.uniffi_slatedb_uniffi_fn_method_admin_list_compactions(
			_pointer, FfiConverterOptionalUint64INSTANCE.Lower(from), FfiConverterOptionalUint64INSTANCE.Lower(to)),
		// pollFn
		func(handle C.uint64_t, continuation C.UniffiRustFutureContinuationCallback, data C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_poll_rust_buffer(handle, continuation, data)
		},
		// freeFn
		func(handle C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_free_rust_buffer(handle)
		},
	)

	if err == nil {
		return res, nil
	}

	return res, err
}

// Lists manifests inside the half-open ID range `[from, to)`.
func (_self *Admin) ListManifests(from *uint64, to *uint64) ([]VersionedManifest, error) {
	_pointer := _self.ffiObject.incrementPointer("*Admin")
	defer _self.ffiObject.decrementPointer()
	res, err := uniffiRustCallAsync[*Error](
		FfiConverterErrorINSTANCE,
		// completeFn
		func(handle C.uint64_t, status *C.RustCallStatus) RustBufferI {
			res := C.ffi_slatedb_uniffi_rust_future_complete_rust_buffer(handle, status)
			return GoRustBuffer{
				inner: res,
			}
		},
		// liftFn
		func(ffi RustBufferI) []VersionedManifest {
			return FfiConverterSequenceVersionedManifestINSTANCE.Lift(ffi)
		},
		C.uniffi_slatedb_uniffi_fn_method_admin_list_manifests(
			_pointer, FfiConverterOptionalUint64INSTANCE.Lower(from), FfiConverterOptionalUint64INSTANCE.Lower(to)),
		// pollFn
		func(handle C.uint64_t, continuation C.UniffiRustFutureContinuationCallback, data C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_poll_rust_buffer(handle, continuation, data)
		},
		// freeFn
		func(handle C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_free_rust_buffer(handle)
		},
	)

	if err == nil {
		return res, nil
	}

	return res, err
}

// Reads a compaction by ULID string from a specific or latest compactions file.
func (_self *Admin) ReadCompaction(compactionId string, compactionsId *uint64) (*Compaction, error) {
	_pointer := _self.ffiObject.incrementPointer("*Admin")
	defer _self.ffiObject.decrementPointer()
	res, err := uniffiRustCallAsync[*Error](
		FfiConverterErrorINSTANCE,
		// completeFn
		func(handle C.uint64_t, status *C.RustCallStatus) RustBufferI {
			res := C.ffi_slatedb_uniffi_rust_future_complete_rust_buffer(handle, status)
			return GoRustBuffer{
				inner: res,
			}
		},
		// liftFn
		func(ffi RustBufferI) *Compaction {
			return FfiConverterOptionalCompactionINSTANCE.Lift(ffi)
		},
		C.uniffi_slatedb_uniffi_fn_method_admin_read_compaction(
			_pointer, FfiConverterStringINSTANCE.Lower(compactionId), FfiConverterOptionalUint64INSTANCE.Lower(compactionsId)),
		// pollFn
		func(handle C.uint64_t, continuation C.UniffiRustFutureContinuationCallback, data C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_poll_rust_buffer(handle, continuation, data)
		},
		// freeFn
		func(handle C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_free_rust_buffer(handle)
		},
	)

	if err == nil {
		return res, nil
	}

	return res, err
}

// Reads a specific compactions file by ID, or the latest when `id` is `None`.
func (_self *Admin) ReadCompactions(id *uint64) (*VersionedCompactions, error) {
	_pointer := _self.ffiObject.incrementPointer("*Admin")
	defer _self.ffiObject.decrementPointer()
	res, err := uniffiRustCallAsync[*Error](
		FfiConverterErrorINSTANCE,
		// completeFn
		func(handle C.uint64_t, status *C.RustCallStatus) RustBufferI {
			res := C.ffi_slatedb_uniffi_rust_future_complete_rust_buffer(handle, status)
			return GoRustBuffer{
				inner: res,
			}
		},
		// liftFn
		func(ffi RustBufferI) *VersionedCompactions {
			return FfiConverterOptionalVersionedCompactionsINSTANCE.Lift(ffi)
		},
		C.uniffi_slatedb_uniffi_fn_method_admin_read_compactions(
			_pointer, FfiConverterOptionalUint64INSTANCE.Lower(id)),
		// pollFn
		func(handle C.uint64_t, continuation C.UniffiRustFutureContinuationCallback, data C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_poll_rust_buffer(handle, continuation, data)
		},
		// freeFn
		func(handle C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_free_rust_buffer(handle)
		},
	)

	if err == nil {
		return res, nil
	}

	return res, err
}

// Reads the latest compactor state view.
func (_self *Admin) ReadCompactorStateView() (CompactorStateView, error) {
	_pointer := _self.ffiObject.incrementPointer("*Admin")
	defer _self.ffiObject.decrementPointer()
	res, err := uniffiRustCallAsync[*Error](
		FfiConverterErrorINSTANCE,
		// completeFn
		func(handle C.uint64_t, status *C.RustCallStatus) RustBufferI {
			res := C.ffi_slatedb_uniffi_rust_future_complete_rust_buffer(handle, status)
			return GoRustBuffer{
				inner: res,
			}
		},
		// liftFn
		func(ffi RustBufferI) CompactorStateView {
			return FfiConverterCompactorStateViewINSTANCE.Lift(ffi)
		},
		C.uniffi_slatedb_uniffi_fn_method_admin_read_compactor_state_view(
			_pointer),
		// pollFn
		func(handle C.uint64_t, continuation C.UniffiRustFutureContinuationCallback, data C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_poll_rust_buffer(handle, continuation, data)
		},
		// freeFn
		func(handle C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_free_rust_buffer(handle)
		},
	)

	if err == nil {
		return res, nil
	}

	return res, err
}

// Reads a specific manifest by ID, or the latest when `id` is `None`.
func (_self *Admin) ReadManifest(id *uint64) (*VersionedManifest, error) {
	_pointer := _self.ffiObject.incrementPointer("*Admin")
	defer _self.ffiObject.decrementPointer()
	res, err := uniffiRustCallAsync[*Error](
		FfiConverterErrorINSTANCE,
		// completeFn
		func(handle C.uint64_t, status *C.RustCallStatus) RustBufferI {
			res := C.ffi_slatedb_uniffi_rust_future_complete_rust_buffer(handle, status)
			return GoRustBuffer{
				inner: res,
			}
		},
		// liftFn
		func(ffi RustBufferI) *VersionedManifest {
			return FfiConverterOptionalVersionedManifestINSTANCE.Lift(ffi)
		},
		C.uniffi_slatedb_uniffi_fn_method_admin_read_manifest(
			_pointer, FfiConverterOptionalUint64INSTANCE.Lower(id)),
		// pollFn
		func(handle C.uint64_t, continuation C.UniffiRustFutureContinuationCallback, data C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_poll_rust_buffer(handle, continuation, data)
		},
		// freeFn
		func(handle C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_free_rust_buffer(handle)
		},
	)

	if err == nil {
		return res, nil
	}

	return res, err
}

// Refresh the lifetime of an existing checkpoint.
func (_self *Admin) RefreshCheckpoint(id string, lifetimeMs *uint64) error {
	_pointer := _self.ffiObject.incrementPointer("*Admin")
	defer _self.ffiObject.decrementPointer()
	_, err := uniffiRustCallAsync[*Error](
		FfiConverterErrorINSTANCE,
		// completeFn
		func(handle C.uint64_t, status *C.RustCallStatus) struct{} {
			C.ffi_slatedb_uniffi_rust_future_complete_void(handle, status)
			return struct{}{}
		},
		// liftFn
		func(_ struct{}) struct{} { return struct{}{} },
		C.uniffi_slatedb_uniffi_fn_method_admin_refresh_checkpoint(
			_pointer, FfiConverterStringINSTANCE.Lower(id), FfiConverterOptionalUint64INSTANCE.Lower(lifetimeMs)),
		// pollFn
		func(handle C.uint64_t, continuation C.UniffiRustFutureContinuationCallback, data C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_poll_void(handle, continuation, data)
		},
		// freeFn
		func(handle C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_free_void(handle)
		},
	)

	if err == nil {
		return nil
	}

	return err
}

// Runs a standalone compaction worker in the foreground until
// `cancellation_token` is cancelled, then shuts it down and returns.
//
// When `options` is `None`, SlateDB's default worker options are used.
func (_self *Admin) RunCompactionWorker(cancellationToken *CancellationToken, options *CompactionWorkerOptions) error {
	_pointer := _self.ffiObject.incrementPointer("*Admin")
	defer _self.ffiObject.decrementPointer()
	_, err := uniffiRustCallAsync[*Error](
		FfiConverterErrorINSTANCE,
		// completeFn
		func(handle C.uint64_t, status *C.RustCallStatus) struct{} {
			C.ffi_slatedb_uniffi_rust_future_complete_void(handle, status)
			return struct{}{}
		},
		// liftFn
		func(_ struct{}) struct{} { return struct{}{} },
		C.uniffi_slatedb_uniffi_fn_method_admin_run_compaction_worker(
			_pointer, FfiConverterCancellationTokenINSTANCE.Lower(cancellationToken), FfiConverterOptionalCompactionWorkerOptionsINSTANCE.Lower(options)),
		// pollFn
		func(handle C.uint64_t, continuation C.UniffiRustFutureContinuationCallback, data C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_poll_void(handle, continuation, data)
		},
		// freeFn
		func(handle C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_free_void(handle)
		},
	)

	if err == nil {
		return nil
	}

	return err
}

// Runs the compactor in the foreground until `cancellation_token` is
// cancelled, then shuts it down and returns.
//
// When `options` is `None`, SlateDB's default compactor options are used,
// which embed a compaction worker. A deployment whose workers are
// separate processes passes options with `worker` unset.
func (_self *Admin) RunCompactor(cancellationToken *CancellationToken, options *CompactorOptions) error {
	_pointer := _self.ffiObject.incrementPointer("*Admin")
	defer _self.ffiObject.decrementPointer()
	_, err := uniffiRustCallAsync[*Error](
		FfiConverterErrorINSTANCE,
		// completeFn
		func(handle C.uint64_t, status *C.RustCallStatus) struct{} {
			C.ffi_slatedb_uniffi_rust_future_complete_void(handle, status)
			return struct{}{}
		},
		// liftFn
		func(_ struct{}) struct{} { return struct{}{} },
		C.uniffi_slatedb_uniffi_fn_method_admin_run_compactor(
			_pointer, FfiConverterCancellationTokenINSTANCE.Lower(cancellationToken), FfiConverterOptionalCompactorOptionsINSTANCE.Lower(options)),
		// pollFn
		func(handle C.uint64_t, continuation C.UniffiRustFutureContinuationCallback, data C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_poll_void(handle, continuation, data)
		},
		// freeFn
		func(handle C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_free_void(handle)
		},
	)

	if err == nil {
		return nil
	}

	return err
}

// Runs the garbage collector in the foreground until `cancellation_token`
// is cancelled, then shuts it down and returns.
//
// When `options` is `None`, SlateDB's default garbage collector options are used.
func (_self *Admin) RunGc(cancellationToken *CancellationToken, options *GarbageCollectorOptions) error {
	_pointer := _self.ffiObject.incrementPointer("*Admin")
	defer _self.ffiObject.decrementPointer()
	_, err := uniffiRustCallAsync[*Error](
		FfiConverterErrorINSTANCE,
		// completeFn
		func(handle C.uint64_t, status *C.RustCallStatus) struct{} {
			C.ffi_slatedb_uniffi_rust_future_complete_void(handle, status)
			return struct{}{}
		},
		// liftFn
		func(_ struct{}) struct{} { return struct{}{} },
		C.uniffi_slatedb_uniffi_fn_method_admin_run_gc(
			_pointer, FfiConverterCancellationTokenINSTANCE.Lower(cancellationToken), FfiConverterOptionalGarbageCollectorOptionsINSTANCE.Lower(options)),
		// pollFn
		func(handle C.uint64_t, continuation C.UniffiRustFutureContinuationCallback, data C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_poll_void(handle, continuation, data)
		},
		// freeFn
		func(handle C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_free_void(handle)
		},
	)

	if err == nil {
		return nil
	}

	return err
}

// Runs the garbage collector once with the provided options.
//
// When `options` is `None`, SlateDB's default garbage collector options are used.
func (_self *Admin) RunGcOnce(options *GarbageCollectorOptions) error {
	_pointer := _self.ffiObject.incrementPointer("*Admin")
	defer _self.ffiObject.decrementPointer()
	_, err := uniffiRustCallAsync[*Error](
		FfiConverterErrorINSTANCE,
		// completeFn
		func(handle C.uint64_t, status *C.RustCallStatus) struct{} {
			C.ffi_slatedb_uniffi_rust_future_complete_void(handle, status)
			return struct{}{}
		},
		// liftFn
		func(_ struct{}) struct{} { return struct{}{} },
		C.uniffi_slatedb_uniffi_fn_method_admin_run_gc_once(
			_pointer, FfiConverterOptionalGarbageCollectorOptionsINSTANCE.Lower(options)),
		// pollFn
		func(handle C.uint64_t, continuation C.UniffiRustFutureContinuationCallback, data C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_poll_void(handle, continuation, data)
		},
		// freeFn
		func(handle C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_free_void(handle)
		},
	)

	if err == nil {
		return nil
	}

	return err
}

// Generate a compaction from a spec and submit it.
//
// ## Returns
// - `Ok(Compaction)`: The submitted compaction.
// - `Err`: If there was an error during submission or reading the submitted compaction.
func (_self *Admin) SubmitCompaction(spec CompactionSpec) (Compaction, error) {
	_pointer := _self.ffiObject.incrementPointer("*Admin")
	defer _self.ffiObject.decrementPointer()
	res, err := uniffiRustCallAsync[*Error](
		FfiConverterErrorINSTANCE,
		// completeFn
		func(handle C.uint64_t, status *C.RustCallStatus) RustBufferI {
			res := C.ffi_slatedb_uniffi_rust_future_complete_rust_buffer(handle, status)
			return GoRustBuffer{
				inner: res,
			}
		},
		// liftFn
		func(ffi RustBufferI) Compaction {
			return FfiConverterCompactionINSTANCE.Lift(ffi)
		},
		C.uniffi_slatedb_uniffi_fn_method_admin_submit_compaction(
			_pointer, FfiConverterCompactionSpecINSTANCE.Lower(spec)),
		// pollFn
		func(handle C.uint64_t, continuation C.UniffiRustFutureContinuationCallback, data C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_poll_rust_buffer(handle, continuation, data)
		},
		// freeFn
		func(handle C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_free_rust_buffer(handle)
		},
	)

	if err == nil {
		return res, nil
	}

	return res, err
}
func (object *Admin) Destroy() {
	runtime.SetFinalizer(object, nil)
	object.ffiObject.destroy()
}

type FfiConverterAdmin struct{}

var FfiConverterAdminINSTANCE = FfiConverterAdmin{}

func (c FfiConverterAdmin) Lift(handle C.uint64_t) *Admin {
	result := &Admin{
		newFfiObject(
			handle,
			func(handle C.uint64_t, status *C.RustCallStatus) C.uint64_t {
				return C.uniffi_slatedb_uniffi_fn_clone_admin(handle, status)
			},
			func(handle C.uint64_t, status *C.RustCallStatus) {
				C.uniffi_slatedb_uniffi_fn_free_admin(handle, status)
			},
		),
	}
	runtime.SetFinalizer(result, (*Admin).Destroy)
	return result
}

func (c FfiConverterAdmin) Read(reader io.Reader) *Admin {
	return c.Lift(C.uint64_t(readUint64(reader)))
}

func (c FfiConverterAdmin) Lower(value *Admin) C.uint64_t {
	// TODO: this is bad - all synchronization from ObjectRuntime.go is discarded here,
	// because the handle will be decremented immediately after this function returns,
	// and someone will be left holding onto a non-locked handle.
	handle := value.ffiObject.incrementPointer("*Admin")
	defer value.ffiObject.decrementPointer()
	return handle
}

func (c FfiConverterAdmin) Write(writer io.Writer, value *Admin) {
	writeUint64(writer, uint64(c.Lower(value)))
}

func LiftFromExternalAdmin(handle uint64) *Admin {
	return FfiConverterAdminINSTANCE.Lift(C.uint64_t(handle))
}

func LowerToExternalAdmin(value *Admin) uint64 {
	return uint64(FfiConverterAdminINSTANCE.Lower(value))
}

type FfiDestroyerAdmin struct{}

func (_ FfiDestroyerAdmin) Destroy(value *Admin) {
	value.Destroy()
}

// Builder for opening an administrative [`crate::Admin`] handle.
//
// Builders are single-use: calling [`AdminBuilder::build`] consumes the builder.
type AdminBuilderInterface interface {
	// Builds the admin handle and consumes this builder.
	Build() (*Admin, error)
	// Sets the seed used for SlateDB's internal random number generation.
	WithSeed(seed uint64) error
	// Reads wall time from `clock` instead of the process clock. Every timer
	// follows it: checkpoint expiry, garbage collector and compactor schedule
	// ticks and the object-store retry backoff. On a frozen mock those wait
	// until the test advances the clock.
	WithSystemClock(clock *SystemClock) error
	// Uses a separate object store for WAL-backed administrative operations.
	WithWalObjectStore(walObjectStore *ObjectStore) error
}

// Builder for opening an administrative [`crate::Admin`] handle.
//
// Builders are single-use: calling [`AdminBuilder::build`] consumes the builder.
type AdminBuilder struct {
	ffiObject FfiObject
}

// Creates a new admin builder for `path` in `object_store`.
func NewAdminBuilder(path string, objectStore *ObjectStore) *AdminBuilder {
	return FfiConverterAdminBuilderINSTANCE.Lift(rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint64_t {
		return C.uniffi_slatedb_uniffi_fn_constructor_adminbuilder_new(FfiConverterStringINSTANCE.Lower(path), FfiConverterObjectStoreINSTANCE.Lower(objectStore), _uniffiStatus)
	}))
}

// Builds the admin handle and consumes this builder.
func (_self *AdminBuilder) Build() (*Admin, error) {
	_pointer := _self.ffiObject.incrementPointer("*AdminBuilder")
	defer _self.ffiObject.decrementPointer()
	_uniffiRV, _uniffiErr := rustCallWithError[*Error](FfiConverterError{}, func(_uniffiStatus *C.RustCallStatus) C.uint64_t {
		return C.uniffi_slatedb_uniffi_fn_method_adminbuilder_build(
			_pointer, _uniffiStatus)
	})
	if _uniffiErr != nil {
		var _uniffiDefaultValue *Admin
		return _uniffiDefaultValue, _uniffiErr
	} else {
		return FfiConverterAdminINSTANCE.Lift(_uniffiRV), nil
	}
}

// Sets the seed used for SlateDB's internal random number generation.
func (_self *AdminBuilder) WithSeed(seed uint64) error {
	_pointer := _self.ffiObject.incrementPointer("*AdminBuilder")
	defer _self.ffiObject.decrementPointer()
	_, _uniffiErr := rustCallWithError[*Error](FfiConverterError{}, func(_uniffiStatus *C.RustCallStatus) bool {
		C.uniffi_slatedb_uniffi_fn_method_adminbuilder_with_seed(
			_pointer, FfiConverterUint64INSTANCE.Lower(seed), _uniffiStatus)
		return false
	})
	return _uniffiErr.AsError()
}

// Reads wall time from `clock` instead of the process clock. Every timer
// follows it: checkpoint expiry, garbage collector and compactor schedule
// ticks and the object-store retry backoff. On a frozen mock those wait
// until the test advances the clock.
func (_self *AdminBuilder) WithSystemClock(clock *SystemClock) error {
	_pointer := _self.ffiObject.incrementPointer("*AdminBuilder")
	defer _self.ffiObject.decrementPointer()
	_, _uniffiErr := rustCallWithError[*Error](FfiConverterError{}, func(_uniffiStatus *C.RustCallStatus) bool {
		C.uniffi_slatedb_uniffi_fn_method_adminbuilder_with_system_clock(
			_pointer, FfiConverterSystemClockINSTANCE.Lower(clock), _uniffiStatus)
		return false
	})
	return _uniffiErr.AsError()
}

// Uses a separate object store for WAL-backed administrative operations.
func (_self *AdminBuilder) WithWalObjectStore(walObjectStore *ObjectStore) error {
	_pointer := _self.ffiObject.incrementPointer("*AdminBuilder")
	defer _self.ffiObject.decrementPointer()
	_, _uniffiErr := rustCallWithError[*Error](FfiConverterError{}, func(_uniffiStatus *C.RustCallStatus) bool {
		C.uniffi_slatedb_uniffi_fn_method_adminbuilder_with_wal_object_store(
			_pointer, FfiConverterObjectStoreINSTANCE.Lower(walObjectStore), _uniffiStatus)
		return false
	})
	return _uniffiErr.AsError()
}
func (object *AdminBuilder) Destroy() {
	runtime.SetFinalizer(object, nil)
	object.ffiObject.destroy()
}

type FfiConverterAdminBuilder struct{}

var FfiConverterAdminBuilderINSTANCE = FfiConverterAdminBuilder{}

func (c FfiConverterAdminBuilder) Lift(handle C.uint64_t) *AdminBuilder {
	result := &AdminBuilder{
		newFfiObject(
			handle,
			func(handle C.uint64_t, status *C.RustCallStatus) C.uint64_t {
				return C.uniffi_slatedb_uniffi_fn_clone_adminbuilder(handle, status)
			},
			func(handle C.uint64_t, status *C.RustCallStatus) {
				C.uniffi_slatedb_uniffi_fn_free_adminbuilder(handle, status)
			},
		),
	}
	runtime.SetFinalizer(result, (*AdminBuilder).Destroy)
	return result
}

func (c FfiConverterAdminBuilder) Read(reader io.Reader) *AdminBuilder {
	return c.Lift(C.uint64_t(readUint64(reader)))
}

func (c FfiConverterAdminBuilder) Lower(value *AdminBuilder) C.uint64_t {
	// TODO: this is bad - all synchronization from ObjectRuntime.go is discarded here,
	// because the handle will be decremented immediately after this function returns,
	// and someone will be left holding onto a non-locked handle.
	handle := value.ffiObject.incrementPointer("*AdminBuilder")
	defer value.ffiObject.decrementPointer()
	return handle
}

func (c FfiConverterAdminBuilder) Write(writer io.Writer, value *AdminBuilder) {
	writeUint64(writer, uint64(c.Lower(value)))
}

func LiftFromExternalAdminBuilder(handle uint64) *AdminBuilder {
	return FfiConverterAdminBuilderINSTANCE.Lift(C.uint64_t(handle))
}

func LowerToExternalAdminBuilder(value *AdminBuilder) uint64 {
	return uint64(FfiConverterAdminBuilderINSTANCE.Lower(value))
}

type FfiDestroyerAdminBuilder struct{}

func (_ FfiDestroyerAdminBuilder) Destroy(value *AdminBuilder) {
	value.Destroy()
}

// Application-provided reversible transform of every SST block, data,
// index, filter and stats alike, applied after compression and before the
// checksum. `decode` must invert `encode` for every block the database
// wrote; the engine records no transformer identity, key id or format
// version, so a block that needs one carries it inside its own bytes.
//
// The engine calls the methods from Tokio's blocking pool, one call per
// block, so a slow transform holds no runtime worker but still delays the
// block it transforms.
type BlockTransformer interface {
	Encode(data []byte) ([]byte, error)
	Decode(data []byte) ([]byte, error)
}

// Application-provided reversible transform of every SST block, data,
// index, filter and stats alike, applied after compression and before the
// checksum. `decode` must invert `encode` for every block the database
// wrote; the engine records no transformer identity, key id or format
// version, so a block that needs one carries it inside its own bytes.
//
// The engine calls the methods from Tokio's blocking pool, one call per
// block, so a slow transform holds no runtime worker but still delays the
// block it transforms.
type BlockTransformerImpl struct {
	ffiObject FfiObject
}

func (_self *BlockTransformerImpl) Encode(data []byte) ([]byte, error) {
	_pointer := _self.ffiObject.incrementPointer("BlockTransformer")
	defer _self.ffiObject.decrementPointer()
	_uniffiRV, _uniffiErr := rustCallWithError[*BlockTransformerCallbackError](FfiConverterBlockTransformerCallbackError{}, func(_uniffiStatus *C.RustCallStatus) RustBufferI {
		return GoRustBuffer{
			inner: C.uniffi_slatedb_uniffi_fn_method_blocktransformer_encode(
				_pointer, FfiConverterBytesINSTANCE.Lower(data), _uniffiStatus),
		}
	})
	if _uniffiErr != nil {
		var _uniffiDefaultValue []byte
		return _uniffiDefaultValue, _uniffiErr
	} else {
		return FfiConverterBytesINSTANCE.Lift(_uniffiRV), nil
	}
}

func (_self *BlockTransformerImpl) Decode(data []byte) ([]byte, error) {
	_pointer := _self.ffiObject.incrementPointer("BlockTransformer")
	defer _self.ffiObject.decrementPointer()
	_uniffiRV, _uniffiErr := rustCallWithError[*BlockTransformerCallbackError](FfiConverterBlockTransformerCallbackError{}, func(_uniffiStatus *C.RustCallStatus) RustBufferI {
		return GoRustBuffer{
			inner: C.uniffi_slatedb_uniffi_fn_method_blocktransformer_decode(
				_pointer, FfiConverterBytesINSTANCE.Lower(data), _uniffiStatus),
		}
	})
	if _uniffiErr != nil {
		var _uniffiDefaultValue []byte
		return _uniffiDefaultValue, _uniffiErr
	} else {
		return FfiConverterBytesINSTANCE.Lift(_uniffiRV), nil
	}
}
func (object *BlockTransformerImpl) Destroy() {
	runtime.SetFinalizer(object, nil)
	object.ffiObject.destroy()
}

type FfiConverterBlockTransformer struct {
	handleMap *concurrentHandleMap[BlockTransformer]
}

var FfiConverterBlockTransformerINSTANCE = FfiConverterBlockTransformer{
	handleMap: newConcurrentHandleMap[BlockTransformer](),
}

func (c FfiConverterBlockTransformer) Lift(handle C.uint64_t) BlockTransformer {
	if uint64(handle)&1 == 0 {
		// Rust-generated handle (even), construct a new object wrapping the handle
		result := &BlockTransformerImpl{
			newFfiObject(
				handle,
				func(handle C.uint64_t, status *C.RustCallStatus) C.uint64_t {
					return C.uniffi_slatedb_uniffi_fn_clone_blocktransformer(handle, status)
				},
				func(handle C.uint64_t, status *C.RustCallStatus) {
					C.uniffi_slatedb_uniffi_fn_free_blocktransformer(handle, status)
				},
			),
		}
		runtime.SetFinalizer(result, (*BlockTransformerImpl).Destroy)
		return result
	} else {
		// Go-generated handle (odd), retrieve from the handle map
		val, ok := c.handleMap.tryGet(uint64(handle))
		if !ok {
			panic(fmt.Errorf("no callback in handle map: %d", handle))
		}
		c.handleMap.remove(uint64(handle))
		return val
	}
}

func (c FfiConverterBlockTransformer) Read(reader io.Reader) BlockTransformer {
	return c.Lift(C.uint64_t(readUint64(reader)))
}

func (c FfiConverterBlockTransformer) Lower(value BlockTransformer) C.uint64_t {
	// TODO: this is bad - all synchronization from ObjectRuntime.go is discarded here,
	// because the handle will be decremented immediately after this function returns,
	// and someone will be left holding onto a non-locked handle.
	if val, ok := value.(*BlockTransformerImpl); ok {
		// Rust-backed object, clone the handle
		handle := val.ffiObject.incrementPointer("BlockTransformer")
		defer val.ffiObject.decrementPointer()
		return handle
	} else {
		// Go-backed object, insert into handle map
		return C.uint64_t(c.handleMap.insert(value))
	}
}

func (c FfiConverterBlockTransformer) Write(writer io.Writer, value BlockTransformer) {
	writeUint64(writer, uint64(c.Lower(value)))
}

func LiftFromExternalBlockTransformer(handle uint64) BlockTransformer {
	return FfiConverterBlockTransformerINSTANCE.Lift(C.uint64_t(handle))
}

func LowerToExternalBlockTransformer(value BlockTransformer) uint64 {
	return uint64(FfiConverterBlockTransformerINSTANCE.Lower(value))
}

type FfiDestroyerBlockTransformer struct{}

func (_ FfiDestroyerBlockTransformer) Destroy(value BlockTransformer) {
	if val, ok := value.(*BlockTransformerImpl); ok {
		val.Destroy()
	}
}

type uniffiCallbackResult C.int8_t

const (
	uniffiIdxCallbackFree               uniffiCallbackResult = 0
	uniffiCallbackResultSuccess         uniffiCallbackResult = 0
	uniffiCallbackResultError           uniffiCallbackResult = 1
	uniffiCallbackUnexpectedResultError uniffiCallbackResult = 2
	uniffiCallbackCancelled             uniffiCallbackResult = 3
)

type concurrentHandleMap[T any] struct {
	handles       map[uint64]T
	currentHandle uint64
	lock          sync.RWMutex
}

func newConcurrentHandleMap[T any]() *concurrentHandleMap[T] {
	return &concurrentHandleMap[T]{
		handles:       map[uint64]T{},
		currentHandle: 1,
	}
}

func (cm *concurrentHandleMap[T]) insert(obj T) uint64 {
	cm.lock.Lock()
	defer cm.lock.Unlock()

	handle := cm.currentHandle
	cm.currentHandle = cm.currentHandle + 2
	cm.handles[handle] = obj
	return handle
}

func (cm *concurrentHandleMap[T]) remove(handle uint64) {
	cm.lock.Lock()
	defer cm.lock.Unlock()

	delete(cm.handles, handle)
}

func (cm *concurrentHandleMap[T]) tryGet(handle uint64) (T, bool) {
	cm.lock.RLock()
	defer cm.lock.RUnlock()

	val, ok := cm.handles[handle]
	return val, ok
}

//export slatedb_uniffi_block_transformer_cgo_dispatchCallbackInterfaceBlockTransformerMethod0
func slatedb_uniffi_block_transformer_cgo_dispatchCallbackInterfaceBlockTransformerMethod0(uniffiHandle C.uint64_t, data C.RustBuffer, uniffiOutReturn *C.RustBuffer, callStatus *C.RustCallStatus) {
	handle := uint64(uniffiHandle)
	uniffiObj, ok := FfiConverterBlockTransformerINSTANCE.handleMap.tryGet(handle)
	if !ok {
		panic(fmt.Errorf("no callback in handle map: %d", handle))
	}

	res, err :=
		uniffiObj.Encode(
			FfiConverterBytesINSTANCE.Lift(GoRustBuffer{
				inner: data,
			}),
		)

	if err != nil {
		var actualError *BlockTransformerCallbackError
		if errors.As(err, &actualError) {
			*callStatus = C.RustCallStatus{
				code:     C.int8_t(uniffiCallbackResultError),
				errorBuf: FfiConverterBlockTransformerCallbackErrorINSTANCE.Lower(actualError),
			}
		} else {
			*callStatus = C.RustCallStatus{
				code: C.int8_t(uniffiCallbackUnexpectedResultError),
			}
		}
		return
	}

	*uniffiOutReturn = FfiConverterBytesINSTANCE.Lower(res)
}

//export slatedb_uniffi_block_transformer_cgo_dispatchCallbackInterfaceBlockTransformerMethod1
func slatedb_uniffi_block_transformer_cgo_dispatchCallbackInterfaceBlockTransformerMethod1(uniffiHandle C.uint64_t, data C.RustBuffer, uniffiOutReturn *C.RustBuffer, callStatus *C.RustCallStatus) {
	handle := uint64(uniffiHandle)
	uniffiObj, ok := FfiConverterBlockTransformerINSTANCE.handleMap.tryGet(handle)
	if !ok {
		panic(fmt.Errorf("no callback in handle map: %d", handle))
	}

	res, err :=
		uniffiObj.Decode(
			FfiConverterBytesINSTANCE.Lift(GoRustBuffer{
				inner: data,
			}),
		)

	if err != nil {
		var actualError *BlockTransformerCallbackError
		if errors.As(err, &actualError) {
			*callStatus = C.RustCallStatus{
				code:     C.int8_t(uniffiCallbackResultError),
				errorBuf: FfiConverterBlockTransformerCallbackErrorINSTANCE.Lower(actualError),
			}
		} else {
			*callStatus = C.RustCallStatus{
				code: C.int8_t(uniffiCallbackUnexpectedResultError),
			}
		}
		return
	}

	*uniffiOutReturn = FfiConverterBytesINSTANCE.Lower(res)
}

var UniffiVTableCallbackInterfaceBlockTransformerINSTANCE = C.UniffiVTableCallbackInterfaceBlockTransformer{
	uniffiFree:  (C.UniffiCallbackInterfaceFree)(C.slatedb_uniffi_block_transformer_cgo_dispatchCallbackInterfaceBlockTransformerFree),
	uniffiClone: (C.UniffiCallbackInterfaceClone)(C.slatedb_uniffi_block_transformer_cgo_dispatchCallbackInterfaceBlockTransformerClone),
	encode:      (C.UniffiCallbackInterfaceBlockTransformerMethod0)(C.slatedb_uniffi_block_transformer_cgo_dispatchCallbackInterfaceBlockTransformerMethod0),
	decode:      (C.UniffiCallbackInterfaceBlockTransformerMethod1)(C.slatedb_uniffi_block_transformer_cgo_dispatchCallbackInterfaceBlockTransformerMethod1),
}

//export slatedb_uniffi_block_transformer_cgo_dispatchCallbackInterfaceBlockTransformerFree
func slatedb_uniffi_block_transformer_cgo_dispatchCallbackInterfaceBlockTransformerFree(handle C.uint64_t) {
	FfiConverterBlockTransformerINSTANCE.handleMap.remove(uint64(handle))
}

//export slatedb_uniffi_block_transformer_cgo_dispatchCallbackInterfaceBlockTransformerClone
func slatedb_uniffi_block_transformer_cgo_dispatchCallbackInterfaceBlockTransformerClone(handle C.uint64_t) C.uint64_t {
	val, ok := FfiConverterBlockTransformerINSTANCE.handleMap.tryGet(uint64(handle))
	if !ok {
		panic(fmt.Errorf("no callback in handle map: %d", handle))
	}
	return C.uint64_t(FfiConverterBlockTransformerINSTANCE.handleMap.insert(val))
}

func (c FfiConverterBlockTransformer) register() {
	C.uniffi_slatedb_uniffi_fn_init_callback_vtable_blocktransformer(&UniffiVTableCallbackInterfaceBlockTransformerINSTANCE)
}

// A handle that stops a foreground `Admin` loop such as `run_gc` or
// `run_compactor`. Cancelling is idempotent and may happen from any thread
// before or after the loop starts; a loop given an already cancelled token
// returns without starting. Dropping a loop's future stops the loop as well.
type CancellationTokenInterface interface {
	// Requests shutdown of every loop holding this token.
	Cancel()
	IsCancelled() bool
}

// A handle that stops a foreground `Admin` loop such as `run_gc` or
// `run_compactor`. Cancelling is idempotent and may happen from any thread
// before or after the loop starts; a loop given an already cancelled token
// returns without starting. Dropping a loop's future stops the loop as well.
type CancellationToken struct {
	ffiObject FfiObject
}

func NewCancellationToken() *CancellationToken {
	return FfiConverterCancellationTokenINSTANCE.Lift(rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint64_t {
		return C.uniffi_slatedb_uniffi_fn_constructor_cancellationtoken_new(_uniffiStatus)
	}))
}

// Requests shutdown of every loop holding this token.
func (_self *CancellationToken) Cancel() {
	_pointer := _self.ffiObject.incrementPointer("*CancellationToken")
	defer _self.ffiObject.decrementPointer()
	rustCall(func(_uniffiStatus *C.RustCallStatus) bool {
		C.uniffi_slatedb_uniffi_fn_method_cancellationtoken_cancel(
			_pointer, _uniffiStatus)
		return false
	})
}

func (_self *CancellationToken) IsCancelled() bool {
	_pointer := _self.ffiObject.incrementPointer("*CancellationToken")
	defer _self.ffiObject.decrementPointer()
	return FfiConverterBoolINSTANCE.Lift(rustCall(func(_uniffiStatus *C.RustCallStatus) C.int8_t {
		return C.uniffi_slatedb_uniffi_fn_method_cancellationtoken_is_cancelled(
			_pointer, _uniffiStatus)
	}))
}
func (object *CancellationToken) Destroy() {
	runtime.SetFinalizer(object, nil)
	object.ffiObject.destroy()
}

type FfiConverterCancellationToken struct{}

var FfiConverterCancellationTokenINSTANCE = FfiConverterCancellationToken{}

func (c FfiConverterCancellationToken) Lift(handle C.uint64_t) *CancellationToken {
	result := &CancellationToken{
		newFfiObject(
			handle,
			func(handle C.uint64_t, status *C.RustCallStatus) C.uint64_t {
				return C.uniffi_slatedb_uniffi_fn_clone_cancellationtoken(handle, status)
			},
			func(handle C.uint64_t, status *C.RustCallStatus) {
				C.uniffi_slatedb_uniffi_fn_free_cancellationtoken(handle, status)
			},
		),
	}
	runtime.SetFinalizer(result, (*CancellationToken).Destroy)
	return result
}

func (c FfiConverterCancellationToken) Read(reader io.Reader) *CancellationToken {
	return c.Lift(C.uint64_t(readUint64(reader)))
}

func (c FfiConverterCancellationToken) Lower(value *CancellationToken) C.uint64_t {
	// TODO: this is bad - all synchronization from ObjectRuntime.go is discarded here,
	// because the handle will be decremented immediately after this function returns,
	// and someone will be left holding onto a non-locked handle.
	handle := value.ffiObject.incrementPointer("*CancellationToken")
	defer value.ffiObject.decrementPointer()
	return handle
}

func (c FfiConverterCancellationToken) Write(writer io.Writer, value *CancellationToken) {
	writeUint64(writer, uint64(c.Lower(value)))
}

func LiftFromExternalCancellationToken(handle uint64) *CancellationToken {
	return FfiConverterCancellationTokenINSTANCE.Lift(C.uint64_t(handle))
}

func LowerToExternalCancellationToken(value *CancellationToken) uint64 {
	return uint64(FfiConverterCancellationTokenINSTANCE.Lower(value))
}

type FfiDestroyerCancellationToken struct{}

func (_ FfiDestroyerCancellationToken) Destroy(value *CancellationToken) {
	value.Destroy()
}

type CloneBuilderInterface interface {
	// Runs the clone operation and consumes this builder.
	Build() error
	WithClonePath(clonePath string) error
	WithObjectStore(objectStore *ObjectStore) error
	WithProjectionRange(projectionRange *KeyRange) error
	WithSeed(seed uint64) error
	WithSource(source CloneSourceSpec) error
	WithWalObjectStore(walObjectStore *ObjectStore) error
}
type CloneBuilder struct {
	ffiObject FfiObject
}

// Runs the clone operation and consumes this builder.
func (_self *CloneBuilder) Build() error {
	_pointer := _self.ffiObject.incrementPointer("*CloneBuilder")
	defer _self.ffiObject.decrementPointer()
	_, err := uniffiRustCallAsync[*Error](
		FfiConverterErrorINSTANCE,
		// completeFn
		func(handle C.uint64_t, status *C.RustCallStatus) struct{} {
			C.ffi_slatedb_uniffi_rust_future_complete_void(handle, status)
			return struct{}{}
		},
		// liftFn
		func(_ struct{}) struct{} { return struct{}{} },
		C.uniffi_slatedb_uniffi_fn_method_clonebuilder_build(
			_pointer),
		// pollFn
		func(handle C.uint64_t, continuation C.UniffiRustFutureContinuationCallback, data C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_poll_void(handle, continuation, data)
		},
		// freeFn
		func(handle C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_free_void(handle)
		},
	)

	if err == nil {
		return nil
	}

	return err
}

func (_self *CloneBuilder) WithClonePath(clonePath string) error {
	_pointer := _self.ffiObject.incrementPointer("*CloneBuilder")
	defer _self.ffiObject.decrementPointer()
	_, _uniffiErr := rustCallWithError[*Error](FfiConverterError{}, func(_uniffiStatus *C.RustCallStatus) bool {
		C.uniffi_slatedb_uniffi_fn_method_clonebuilder_with_clone_path(
			_pointer, FfiConverterStringINSTANCE.Lower(clonePath), _uniffiStatus)
		return false
	})
	return _uniffiErr.AsError()
}

func (_self *CloneBuilder) WithObjectStore(objectStore *ObjectStore) error {
	_pointer := _self.ffiObject.incrementPointer("*CloneBuilder")
	defer _self.ffiObject.decrementPointer()
	_, _uniffiErr := rustCallWithError[*Error](FfiConverterError{}, func(_uniffiStatus *C.RustCallStatus) bool {
		C.uniffi_slatedb_uniffi_fn_method_clonebuilder_with_object_store(
			_pointer, FfiConverterObjectStoreINSTANCE.Lower(objectStore), _uniffiStatus)
		return false
	})
	return _uniffiErr.AsError()
}

func (_self *CloneBuilder) WithProjectionRange(projectionRange *KeyRange) error {
	_pointer := _self.ffiObject.incrementPointer("*CloneBuilder")
	defer _self.ffiObject.decrementPointer()
	_, _uniffiErr := rustCallWithError[*Error](FfiConverterError{}, func(_uniffiStatus *C.RustCallStatus) bool {
		C.uniffi_slatedb_uniffi_fn_method_clonebuilder_with_projection_range(
			_pointer, FfiConverterOptionalKeyRangeINSTANCE.Lower(projectionRange), _uniffiStatus)
		return false
	})
	return _uniffiErr.AsError()
}

func (_self *CloneBuilder) WithSeed(seed uint64) error {
	_pointer := _self.ffiObject.incrementPointer("*CloneBuilder")
	defer _self.ffiObject.decrementPointer()
	_, _uniffiErr := rustCallWithError[*Error](FfiConverterError{}, func(_uniffiStatus *C.RustCallStatus) bool {
		C.uniffi_slatedb_uniffi_fn_method_clonebuilder_with_seed(
			_pointer, FfiConverterUint64INSTANCE.Lower(seed), _uniffiStatus)
		return false
	})
	return _uniffiErr.AsError()
}

func (_self *CloneBuilder) WithSource(source CloneSourceSpec) error {
	_pointer := _self.ffiObject.incrementPointer("*CloneBuilder")
	defer _self.ffiObject.decrementPointer()
	_, _uniffiErr := rustCallWithError[*Error](FfiConverterError{}, func(_uniffiStatus *C.RustCallStatus) bool {
		C.uniffi_slatedb_uniffi_fn_method_clonebuilder_with_source(
			_pointer, FfiConverterCloneSourceSpecINSTANCE.Lower(source), _uniffiStatus)
		return false
	})
	return _uniffiErr.AsError()
}

func (_self *CloneBuilder) WithWalObjectStore(walObjectStore *ObjectStore) error {
	_pointer := _self.ffiObject.incrementPointer("*CloneBuilder")
	defer _self.ffiObject.decrementPointer()
	_, _uniffiErr := rustCallWithError[*Error](FfiConverterError{}, func(_uniffiStatus *C.RustCallStatus) bool {
		C.uniffi_slatedb_uniffi_fn_method_clonebuilder_with_wal_object_store(
			_pointer, FfiConverterObjectStoreINSTANCE.Lower(walObjectStore), _uniffiStatus)
		return false
	})
	return _uniffiErr.AsError()
}
func (object *CloneBuilder) Destroy() {
	runtime.SetFinalizer(object, nil)
	object.ffiObject.destroy()
}

type FfiConverterCloneBuilder struct{}

var FfiConverterCloneBuilderINSTANCE = FfiConverterCloneBuilder{}

func (c FfiConverterCloneBuilder) Lift(handle C.uint64_t) *CloneBuilder {
	result := &CloneBuilder{
		newFfiObject(
			handle,
			func(handle C.uint64_t, status *C.RustCallStatus) C.uint64_t {
				return C.uniffi_slatedb_uniffi_fn_clone_clonebuilder(handle, status)
			},
			func(handle C.uint64_t, status *C.RustCallStatus) {
				C.uniffi_slatedb_uniffi_fn_free_clonebuilder(handle, status)
			},
		),
	}
	runtime.SetFinalizer(result, (*CloneBuilder).Destroy)
	return result
}

func (c FfiConverterCloneBuilder) Read(reader io.Reader) *CloneBuilder {
	return c.Lift(C.uint64_t(readUint64(reader)))
}

func (c FfiConverterCloneBuilder) Lower(value *CloneBuilder) C.uint64_t {
	// TODO: this is bad - all synchronization from ObjectRuntime.go is discarded here,
	// because the handle will be decremented immediately after this function returns,
	// and someone will be left holding onto a non-locked handle.
	handle := value.ffiObject.incrementPointer("*CloneBuilder")
	defer value.ffiObject.decrementPointer()
	return handle
}

func (c FfiConverterCloneBuilder) Write(writer io.Writer, value *CloneBuilder) {
	writeUint64(writer, uint64(c.Lower(value)))
}

func LiftFromExternalCloneBuilder(handle uint64) *CloneBuilder {
	return FfiConverterCloneBuilderINSTANCE.Lift(C.uint64_t(handle))
}

func LowerToExternalCloneBuilder(value *CloneBuilder) uint64 {
	return uint64(FfiConverterCloneBuilderINSTANCE.Lower(value))
}

type FfiDestroyerCloneBuilder struct{}

func (_ FfiDestroyerCloneBuilder) Destroy(value *CloneBuilder) {
	value.Destroy()
}

// Handle for a monotonic counter metric.
type Counter interface {
	// Adds `value` to the counter.
	Increment(value uint64)
}

// Handle for a monotonic counter metric.
type CounterImpl struct {
	ffiObject FfiObject
}

// Adds `value` to the counter.
func (_self *CounterImpl) Increment(value uint64) {
	_pointer := _self.ffiObject.incrementPointer("Counter")
	defer _self.ffiObject.decrementPointer()
	rustCall(func(_uniffiStatus *C.RustCallStatus) bool {
		C.uniffi_slatedb_uniffi_fn_method_counter_increment(
			_pointer, FfiConverterUint64INSTANCE.Lower(value), _uniffiStatus)
		return false
	})
}
func (object *CounterImpl) Destroy() {
	runtime.SetFinalizer(object, nil)
	object.ffiObject.destroy()
}

type FfiConverterCounter struct {
	handleMap *concurrentHandleMap[Counter]
}

var FfiConverterCounterINSTANCE = FfiConverterCounter{
	handleMap: newConcurrentHandleMap[Counter](),
}

func (c FfiConverterCounter) Lift(handle C.uint64_t) Counter {
	if uint64(handle)&1 == 0 {
		// Rust-generated handle (even), construct a new object wrapping the handle
		result := &CounterImpl{
			newFfiObject(
				handle,
				func(handle C.uint64_t, status *C.RustCallStatus) C.uint64_t {
					return C.uniffi_slatedb_uniffi_fn_clone_counter(handle, status)
				},
				func(handle C.uint64_t, status *C.RustCallStatus) {
					C.uniffi_slatedb_uniffi_fn_free_counter(handle, status)
				},
			),
		}
		runtime.SetFinalizer(result, (*CounterImpl).Destroy)
		return result
	} else {
		// Go-generated handle (odd), retrieve from the handle map
		val, ok := c.handleMap.tryGet(uint64(handle))
		if !ok {
			panic(fmt.Errorf("no callback in handle map: %d", handle))
		}
		c.handleMap.remove(uint64(handle))
		return val
	}
}

func (c FfiConverterCounter) Read(reader io.Reader) Counter {
	return c.Lift(C.uint64_t(readUint64(reader)))
}

func (c FfiConverterCounter) Lower(value Counter) C.uint64_t {
	// TODO: this is bad - all synchronization from ObjectRuntime.go is discarded here,
	// because the handle will be decremented immediately after this function returns,
	// and someone will be left holding onto a non-locked handle.
	if val, ok := value.(*CounterImpl); ok {
		// Rust-backed object, clone the handle
		handle := val.ffiObject.incrementPointer("Counter")
		defer val.ffiObject.decrementPointer()
		return handle
	} else {
		// Go-backed object, insert into handle map
		return C.uint64_t(c.handleMap.insert(value))
	}
}

func (c FfiConverterCounter) Write(writer io.Writer, value Counter) {
	writeUint64(writer, uint64(c.Lower(value)))
}

func LiftFromExternalCounter(handle uint64) Counter {
	return FfiConverterCounterINSTANCE.Lift(C.uint64_t(handle))
}

func LowerToExternalCounter(value Counter) uint64 {
	return uint64(FfiConverterCounterINSTANCE.Lower(value))
}

type FfiDestroyerCounter struct{}

func (_ FfiDestroyerCounter) Destroy(value Counter) {
	if val, ok := value.(*CounterImpl); ok {
		val.Destroy()
	}
}

//export slatedb_uniffi_metrics_cgo_dispatchCallbackInterfaceCounterMethod0
func slatedb_uniffi_metrics_cgo_dispatchCallbackInterfaceCounterMethod0(uniffiHandle C.uint64_t, value C.uint64_t, uniffiOutReturn *C.void, callStatus *C.RustCallStatus) {
	handle := uint64(uniffiHandle)
	uniffiObj, ok := FfiConverterCounterINSTANCE.handleMap.tryGet(handle)
	if !ok {
		panic(fmt.Errorf("no callback in handle map: %d", handle))
	}

	uniffiObj.Increment(
		FfiConverterUint64INSTANCE.Lift(value),
	)

}

var UniffiVTableCallbackInterfaceCounterINSTANCE = C.UniffiVTableCallbackInterfaceCounter{
	uniffiFree:  (C.UniffiCallbackInterfaceFree)(C.slatedb_uniffi_metrics_cgo_dispatchCallbackInterfaceCounterFree),
	uniffiClone: (C.UniffiCallbackInterfaceClone)(C.slatedb_uniffi_metrics_cgo_dispatchCallbackInterfaceCounterClone),
	increment:   (C.UniffiCallbackInterfaceCounterMethod0)(C.slatedb_uniffi_metrics_cgo_dispatchCallbackInterfaceCounterMethod0),
}

//export slatedb_uniffi_metrics_cgo_dispatchCallbackInterfaceCounterFree
func slatedb_uniffi_metrics_cgo_dispatchCallbackInterfaceCounterFree(handle C.uint64_t) {
	FfiConverterCounterINSTANCE.handleMap.remove(uint64(handle))
}

//export slatedb_uniffi_metrics_cgo_dispatchCallbackInterfaceCounterClone
func slatedb_uniffi_metrics_cgo_dispatchCallbackInterfaceCounterClone(handle C.uint64_t) C.uint64_t {
	val, ok := FfiConverterCounterINSTANCE.handleMap.tryGet(uint64(handle))
	if !ok {
		panic(fmt.Errorf("no callback in handle map: %d", handle))
	}
	return C.uint64_t(FfiConverterCounterINSTANCE.handleMap.insert(val))
}

func (c FfiConverterCounter) register() {
	C.uniffi_slatedb_uniffi_fn_init_callback_vtable_counter(&UniffiVTableCallbackInterfaceCounterINSTANCE)
}

// A writable SlateDB handle.
type DbInterface interface {
	// Starts a transaction at the requested isolation level.
	Begin(isolationLevel IsolationLevel) (*DbTransaction, error)
	// Deletes `key` and returns metadata for the write.
	Delete(key []byte) (*WriteHandle, error)
	// Deletes `key` using custom write options.
	DeleteWithOptions(key []byte, options WriteOptions) (*WriteHandle, error)
	// Best-effort eviction of block-cache entries for one SST.
	//
	// If no block cache is configured, or if the SST is not reachable from
	// the current manifest, the call is a no-op that returns `Ok(())`.
	EvictCachedSst(sstId SsTableId) error
	// Flushes the default storage layer.
	Flush() error
	// Sends this Db's cached data to disk.
	//
	// This moves data for this instance's scope id from memory to disk.
	// It frees memory now, and protects the data from an ungraceful
	// process exit later. A later instance with the same scope id can
	// read the data back from disk.
	//
	// This affects the whole scope, not only this instance's own reads
	// and writes. If another instance uses the same scope id, this call
	// also flushes that instance's data.
	//
	// Does nothing if no block cache is set, or if the cache has no disk
	// storage.
	FlushCacheToDisk() error
	// Flushes according to the provided flush options.
	FlushWithOptions(options FlushOptions) error
	// Reads the current value for `key`.
	Get(key []byte) (*[]byte, error)
	// Reads the current row version for `key`, including metadata.
	GetKeyValue(key []byte) (*KeyValue, error)
	// Reads the current row version for `key` using custom read options.
	GetKeyValueWithOptions(key []byte, options ReadOptions) (*KeyValue, error)
	// Reads the current value for `key` using custom read options.
	GetWithOptions(key []byte, options ReadOptions) (*[]byte, error)
	// Appends a merge operand for `key` and returns metadata for the write.
	Merge(key []byte, operand []byte) (*WriteHandle, error)
	// Appends a merge operand using custom merge and write options.
	MergeWithOptions(key []byte, operand []byte, mergeOptions MergeOptions, writeOptions WriteOptions) (*WriteHandle, error)
	// Inserts or overwrites a value and returns metadata for the write.
	//
	// Keys must be non-empty and at most `u32::MAX` bytes. Values must be at
	// most `u32::MAX` bytes.
	Put(key []byte, value []byte) (*WriteHandle, error)
	// Inserts or overwrites a value using custom put and write options.
	PutWithOptions(key []byte, value []byte, putOptions PutOptions, writeOptions WriteOptions) (*WriteHandle, error)
	// Scans rows inside `range`.
	Scan(varRange KeyRange) (*DbIterator, error)
	// Scans rows whose keys start with `prefix`, restricted to `subrange`.
	ScanPrefix(prefix []byte, subrange KeyRange) (*DbIterator, error)
	// Scans rows whose keys start with `prefix`, restricted to `subrange`,
	// using custom scan options.
	ScanPrefixWithOptions(prefix []byte, subrange KeyRange, options ScanOptions) (*DbIterator, error)
	// Scans rows inside `range` using custom scan options.
	ScanWithOptions(varRange KeyRange, options ScanOptions) (*DbIterator, error)
	// Flushes outstanding work and closes the database.
	Shutdown() error
	// Performs the requested final flush and closes the database.
	ShutdownWithOptions(options CloseOptions) error
	// Creates a read-only snapshot representing a consistent point in time.
	Snapshot() (*DbSnapshot, error)
	// Returns the latest database status snapshot, including the segment
	// prefixes (RFC-0024) live as of the snapshot (see [`DbStatus::segments`]).
	Status() DbStatus
	// Subscribes to durability and lifecycle changes.
	Subscribe() *DbStatusSubscription
	// Warms selected cache content for one SST.
	//
	// Returns `Err` on the first failing target. If no block cache is
	// configured, or if the SST is not reachable from the current manifest,
	// the call is a no-op that returns `Ok(())`.
	WarmSst(sstId SsTableId, targets []CacheTarget) error
	// Applies all operations in `batch` atomically.
	//
	// The provided batch is consumed and cannot be reused afterwards.
	Write(batch *WriteBatch) (*WriteHandle, error)
	// Applies all operations in `batch` atomically using custom write options.
	//
	// The provided batch is consumed and cannot be reused afterwards.
	WriteWithOptions(batch *WriteBatch, options WriteOptions) (*WriteHandle, error)
}

// A writable SlateDB handle.
type Db struct {
	ffiObject FfiObject
}

// Starts a transaction at the requested isolation level.
func (_self *Db) Begin(isolationLevel IsolationLevel) (*DbTransaction, error) {
	_pointer := _self.ffiObject.incrementPointer("*Db")
	defer _self.ffiObject.decrementPointer()
	res, err := uniffiRustCallAsync[*Error](
		FfiConverterErrorINSTANCE,
		// completeFn
		func(handle C.uint64_t, status *C.RustCallStatus) C.uint64_t {
			res := C.ffi_slatedb_uniffi_rust_future_complete_u64(handle, status)
			return res
		},
		// liftFn
		func(ffi C.uint64_t) *DbTransaction {
			return FfiConverterDbTransactionINSTANCE.Lift(ffi)
		},
		C.uniffi_slatedb_uniffi_fn_method_db_begin(
			_pointer, FfiConverterIsolationLevelINSTANCE.Lower(isolationLevel)),
		// pollFn
		func(handle C.uint64_t, continuation C.UniffiRustFutureContinuationCallback, data C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_poll_u64(handle, continuation, data)
		},
		// freeFn
		func(handle C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_free_u64(handle)
		},
	)

	if err == nil {
		return res, nil
	}

	return res, err
}

// Deletes `key` and returns metadata for the write.
func (_self *Db) Delete(key []byte) (*WriteHandle, error) {
	_pointer := _self.ffiObject.incrementPointer("*Db")
	defer _self.ffiObject.decrementPointer()
	res, err := uniffiRustCallAsync[*Error](
		FfiConverterErrorINSTANCE,
		// completeFn
		func(handle C.uint64_t, status *C.RustCallStatus) C.uint64_t {
			res := C.ffi_slatedb_uniffi_rust_future_complete_u64(handle, status)
			return res
		},
		// liftFn
		func(ffi C.uint64_t) *WriteHandle {
			return FfiConverterWriteHandleINSTANCE.Lift(ffi)
		},
		C.uniffi_slatedb_uniffi_fn_method_db_delete(
			_pointer, FfiConverterBytesINSTANCE.Lower(key)),
		// pollFn
		func(handle C.uint64_t, continuation C.UniffiRustFutureContinuationCallback, data C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_poll_u64(handle, continuation, data)
		},
		// freeFn
		func(handle C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_free_u64(handle)
		},
	)

	if err == nil {
		return res, nil
	}

	return res, err
}

// Deletes `key` using custom write options.
func (_self *Db) DeleteWithOptions(key []byte, options WriteOptions) (*WriteHandle, error) {
	_pointer := _self.ffiObject.incrementPointer("*Db")
	defer _self.ffiObject.decrementPointer()
	res, err := uniffiRustCallAsync[*Error](
		FfiConverterErrorINSTANCE,
		// completeFn
		func(handle C.uint64_t, status *C.RustCallStatus) C.uint64_t {
			res := C.ffi_slatedb_uniffi_rust_future_complete_u64(handle, status)
			return res
		},
		// liftFn
		func(ffi C.uint64_t) *WriteHandle {
			return FfiConverterWriteHandleINSTANCE.Lift(ffi)
		},
		C.uniffi_slatedb_uniffi_fn_method_db_delete_with_options(
			_pointer, FfiConverterBytesINSTANCE.Lower(key), FfiConverterWriteOptionsINSTANCE.Lower(options)),
		// pollFn
		func(handle C.uint64_t, continuation C.UniffiRustFutureContinuationCallback, data C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_poll_u64(handle, continuation, data)
		},
		// freeFn
		func(handle C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_free_u64(handle)
		},
	)

	if err == nil {
		return res, nil
	}

	return res, err
}

// Best-effort eviction of block-cache entries for one SST.
//
// If no block cache is configured, or if the SST is not reachable from
// the current manifest, the call is a no-op that returns `Ok(())`.
func (_self *Db) EvictCachedSst(sstId SsTableId) error {
	_pointer := _self.ffiObject.incrementPointer("*Db")
	defer _self.ffiObject.decrementPointer()
	_, err := uniffiRustCallAsync[*Error](
		FfiConverterErrorINSTANCE,
		// completeFn
		func(handle C.uint64_t, status *C.RustCallStatus) struct{} {
			C.ffi_slatedb_uniffi_rust_future_complete_void(handle, status)
			return struct{}{}
		},
		// liftFn
		func(_ struct{}) struct{} { return struct{}{} },
		C.uniffi_slatedb_uniffi_fn_method_db_evict_cached_sst(
			_pointer, FfiConverterSsTableIdINSTANCE.Lower(sstId)),
		// pollFn
		func(handle C.uint64_t, continuation C.UniffiRustFutureContinuationCallback, data C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_poll_void(handle, continuation, data)
		},
		// freeFn
		func(handle C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_free_void(handle)
		},
	)

	if err == nil {
		return nil
	}

	return err
}

// Flushes the default storage layer.
func (_self *Db) Flush() error {
	_pointer := _self.ffiObject.incrementPointer("*Db")
	defer _self.ffiObject.decrementPointer()
	_, err := uniffiRustCallAsync[*Error](
		FfiConverterErrorINSTANCE,
		// completeFn
		func(handle C.uint64_t, status *C.RustCallStatus) struct{} {
			C.ffi_slatedb_uniffi_rust_future_complete_void(handle, status)
			return struct{}{}
		},
		// liftFn
		func(_ struct{}) struct{} { return struct{}{} },
		C.uniffi_slatedb_uniffi_fn_method_db_flush(
			_pointer),
		// pollFn
		func(handle C.uint64_t, continuation C.UniffiRustFutureContinuationCallback, data C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_poll_void(handle, continuation, data)
		},
		// freeFn
		func(handle C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_free_void(handle)
		},
	)

	if err == nil {
		return nil
	}

	return err
}

// Sends this Db's cached data to disk.
//
// This moves data for this instance's scope id from memory to disk.
// It frees memory now, and protects the data from an ungraceful
// process exit later. A later instance with the same scope id can
// read the data back from disk.
//
// This affects the whole scope, not only this instance's own reads
// and writes. If another instance uses the same scope id, this call
// also flushes that instance's data.
//
// Does nothing if no block cache is set, or if the cache has no disk
// storage.
func (_self *Db) FlushCacheToDisk() error {
	_pointer := _self.ffiObject.incrementPointer("*Db")
	defer _self.ffiObject.decrementPointer()
	_, err := uniffiRustCallAsync[*Error](
		FfiConverterErrorINSTANCE,
		// completeFn
		func(handle C.uint64_t, status *C.RustCallStatus) struct{} {
			C.ffi_slatedb_uniffi_rust_future_complete_void(handle, status)
			return struct{}{}
		},
		// liftFn
		func(_ struct{}) struct{} { return struct{}{} },
		C.uniffi_slatedb_uniffi_fn_method_db_flush_cache_to_disk(
			_pointer),
		// pollFn
		func(handle C.uint64_t, continuation C.UniffiRustFutureContinuationCallback, data C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_poll_void(handle, continuation, data)
		},
		// freeFn
		func(handle C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_free_void(handle)
		},
	)

	if err == nil {
		return nil
	}

	return err
}

// Flushes according to the provided flush options.
func (_self *Db) FlushWithOptions(options FlushOptions) error {
	_pointer := _self.ffiObject.incrementPointer("*Db")
	defer _self.ffiObject.decrementPointer()
	_, err := uniffiRustCallAsync[*Error](
		FfiConverterErrorINSTANCE,
		// completeFn
		func(handle C.uint64_t, status *C.RustCallStatus) struct{} {
			C.ffi_slatedb_uniffi_rust_future_complete_void(handle, status)
			return struct{}{}
		},
		// liftFn
		func(_ struct{}) struct{} { return struct{}{} },
		C.uniffi_slatedb_uniffi_fn_method_db_flush_with_options(
			_pointer, FfiConverterFlushOptionsINSTANCE.Lower(options)),
		// pollFn
		func(handle C.uint64_t, continuation C.UniffiRustFutureContinuationCallback, data C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_poll_void(handle, continuation, data)
		},
		// freeFn
		func(handle C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_free_void(handle)
		},
	)

	if err == nil {
		return nil
	}

	return err
}

// Reads the current value for `key`.
func (_self *Db) Get(key []byte) (*[]byte, error) {
	_pointer := _self.ffiObject.incrementPointer("*Db")
	defer _self.ffiObject.decrementPointer()
	res, err := uniffiRustCallAsync[*Error](
		FfiConverterErrorINSTANCE,
		// completeFn
		func(handle C.uint64_t, status *C.RustCallStatus) RustBufferI {
			res := C.ffi_slatedb_uniffi_rust_future_complete_rust_buffer(handle, status)
			return GoRustBuffer{
				inner: res,
			}
		},
		// liftFn
		func(ffi RustBufferI) *[]byte {
			return FfiConverterOptionalBytesINSTANCE.Lift(ffi)
		},
		C.uniffi_slatedb_uniffi_fn_method_db_get(
			_pointer, FfiConverterBytesINSTANCE.Lower(key)),
		// pollFn
		func(handle C.uint64_t, continuation C.UniffiRustFutureContinuationCallback, data C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_poll_rust_buffer(handle, continuation, data)
		},
		// freeFn
		func(handle C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_free_rust_buffer(handle)
		},
	)

	if err == nil {
		return res, nil
	}

	return res, err
}

// Reads the current row version for `key`, including metadata.
func (_self *Db) GetKeyValue(key []byte) (*KeyValue, error) {
	_pointer := _self.ffiObject.incrementPointer("*Db")
	defer _self.ffiObject.decrementPointer()
	res, err := uniffiRustCallAsync[*Error](
		FfiConverterErrorINSTANCE,
		// completeFn
		func(handle C.uint64_t, status *C.RustCallStatus) RustBufferI {
			res := C.ffi_slatedb_uniffi_rust_future_complete_rust_buffer(handle, status)
			return GoRustBuffer{
				inner: res,
			}
		},
		// liftFn
		func(ffi RustBufferI) *KeyValue {
			return FfiConverterOptionalKeyValueINSTANCE.Lift(ffi)
		},
		C.uniffi_slatedb_uniffi_fn_method_db_get_key_value(
			_pointer, FfiConverterBytesINSTANCE.Lower(key)),
		// pollFn
		func(handle C.uint64_t, continuation C.UniffiRustFutureContinuationCallback, data C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_poll_rust_buffer(handle, continuation, data)
		},
		// freeFn
		func(handle C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_free_rust_buffer(handle)
		},
	)

	if err == nil {
		return res, nil
	}

	return res, err
}

// Reads the current row version for `key` using custom read options.
func (_self *Db) GetKeyValueWithOptions(key []byte, options ReadOptions) (*KeyValue, error) {
	_pointer := _self.ffiObject.incrementPointer("*Db")
	defer _self.ffiObject.decrementPointer()
	res, err := uniffiRustCallAsync[*Error](
		FfiConverterErrorINSTANCE,
		// completeFn
		func(handle C.uint64_t, status *C.RustCallStatus) RustBufferI {
			res := C.ffi_slatedb_uniffi_rust_future_complete_rust_buffer(handle, status)
			return GoRustBuffer{
				inner: res,
			}
		},
		// liftFn
		func(ffi RustBufferI) *KeyValue {
			return FfiConverterOptionalKeyValueINSTANCE.Lift(ffi)
		},
		C.uniffi_slatedb_uniffi_fn_method_db_get_key_value_with_options(
			_pointer, FfiConverterBytesINSTANCE.Lower(key), FfiConverterReadOptionsINSTANCE.Lower(options)),
		// pollFn
		func(handle C.uint64_t, continuation C.UniffiRustFutureContinuationCallback, data C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_poll_rust_buffer(handle, continuation, data)
		},
		// freeFn
		func(handle C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_free_rust_buffer(handle)
		},
	)

	if err == nil {
		return res, nil
	}

	return res, err
}

// Reads the current value for `key` using custom read options.
func (_self *Db) GetWithOptions(key []byte, options ReadOptions) (*[]byte, error) {
	_pointer := _self.ffiObject.incrementPointer("*Db")
	defer _self.ffiObject.decrementPointer()
	res, err := uniffiRustCallAsync[*Error](
		FfiConverterErrorINSTANCE,
		// completeFn
		func(handle C.uint64_t, status *C.RustCallStatus) RustBufferI {
			res := C.ffi_slatedb_uniffi_rust_future_complete_rust_buffer(handle, status)
			return GoRustBuffer{
				inner: res,
			}
		},
		// liftFn
		func(ffi RustBufferI) *[]byte {
			return FfiConverterOptionalBytesINSTANCE.Lift(ffi)
		},
		C.uniffi_slatedb_uniffi_fn_method_db_get_with_options(
			_pointer, FfiConverterBytesINSTANCE.Lower(key), FfiConverterReadOptionsINSTANCE.Lower(options)),
		// pollFn
		func(handle C.uint64_t, continuation C.UniffiRustFutureContinuationCallback, data C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_poll_rust_buffer(handle, continuation, data)
		},
		// freeFn
		func(handle C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_free_rust_buffer(handle)
		},
	)

	if err == nil {
		return res, nil
	}

	return res, err
}

// Appends a merge operand for `key` and returns metadata for the write.
func (_self *Db) Merge(key []byte, operand []byte) (*WriteHandle, error) {
	_pointer := _self.ffiObject.incrementPointer("*Db")
	defer _self.ffiObject.decrementPointer()
	res, err := uniffiRustCallAsync[*Error](
		FfiConverterErrorINSTANCE,
		// completeFn
		func(handle C.uint64_t, status *C.RustCallStatus) C.uint64_t {
			res := C.ffi_slatedb_uniffi_rust_future_complete_u64(handle, status)
			return res
		},
		// liftFn
		func(ffi C.uint64_t) *WriteHandle {
			return FfiConverterWriteHandleINSTANCE.Lift(ffi)
		},
		C.uniffi_slatedb_uniffi_fn_method_db_merge(
			_pointer, FfiConverterBytesINSTANCE.Lower(key), FfiConverterBytesINSTANCE.Lower(operand)),
		// pollFn
		func(handle C.uint64_t, continuation C.UniffiRustFutureContinuationCallback, data C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_poll_u64(handle, continuation, data)
		},
		// freeFn
		func(handle C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_free_u64(handle)
		},
	)

	if err == nil {
		return res, nil
	}

	return res, err
}

// Appends a merge operand using custom merge and write options.
func (_self *Db) MergeWithOptions(key []byte, operand []byte, mergeOptions MergeOptions, writeOptions WriteOptions) (*WriteHandle, error) {
	_pointer := _self.ffiObject.incrementPointer("*Db")
	defer _self.ffiObject.decrementPointer()
	res, err := uniffiRustCallAsync[*Error](
		FfiConverterErrorINSTANCE,
		// completeFn
		func(handle C.uint64_t, status *C.RustCallStatus) C.uint64_t {
			res := C.ffi_slatedb_uniffi_rust_future_complete_u64(handle, status)
			return res
		},
		// liftFn
		func(ffi C.uint64_t) *WriteHandle {
			return FfiConverterWriteHandleINSTANCE.Lift(ffi)
		},
		C.uniffi_slatedb_uniffi_fn_method_db_merge_with_options(
			_pointer, FfiConverterBytesINSTANCE.Lower(key), FfiConverterBytesINSTANCE.Lower(operand), FfiConverterMergeOptionsINSTANCE.Lower(mergeOptions), FfiConverterWriteOptionsINSTANCE.Lower(writeOptions)),
		// pollFn
		func(handle C.uint64_t, continuation C.UniffiRustFutureContinuationCallback, data C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_poll_u64(handle, continuation, data)
		},
		// freeFn
		func(handle C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_free_u64(handle)
		},
	)

	if err == nil {
		return res, nil
	}

	return res, err
}

// Inserts or overwrites a value and returns metadata for the write.
//
// Keys must be non-empty and at most `u32::MAX` bytes. Values must be at
// most `u32::MAX` bytes.
func (_self *Db) Put(key []byte, value []byte) (*WriteHandle, error) {
	_pointer := _self.ffiObject.incrementPointer("*Db")
	defer _self.ffiObject.decrementPointer()
	res, err := uniffiRustCallAsync[*Error](
		FfiConverterErrorINSTANCE,
		// completeFn
		func(handle C.uint64_t, status *C.RustCallStatus) C.uint64_t {
			res := C.ffi_slatedb_uniffi_rust_future_complete_u64(handle, status)
			return res
		},
		// liftFn
		func(ffi C.uint64_t) *WriteHandle {
			return FfiConverterWriteHandleINSTANCE.Lift(ffi)
		},
		C.uniffi_slatedb_uniffi_fn_method_db_put(
			_pointer, FfiConverterBytesINSTANCE.Lower(key), FfiConverterBytesINSTANCE.Lower(value)),
		// pollFn
		func(handle C.uint64_t, continuation C.UniffiRustFutureContinuationCallback, data C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_poll_u64(handle, continuation, data)
		},
		// freeFn
		func(handle C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_free_u64(handle)
		},
	)

	if err == nil {
		return res, nil
	}

	return res, err
}

// Inserts or overwrites a value using custom put and write options.
func (_self *Db) PutWithOptions(key []byte, value []byte, putOptions PutOptions, writeOptions WriteOptions) (*WriteHandle, error) {
	_pointer := _self.ffiObject.incrementPointer("*Db")
	defer _self.ffiObject.decrementPointer()
	res, err := uniffiRustCallAsync[*Error](
		FfiConverterErrorINSTANCE,
		// completeFn
		func(handle C.uint64_t, status *C.RustCallStatus) C.uint64_t {
			res := C.ffi_slatedb_uniffi_rust_future_complete_u64(handle, status)
			return res
		},
		// liftFn
		func(ffi C.uint64_t) *WriteHandle {
			return FfiConverterWriteHandleINSTANCE.Lift(ffi)
		},
		C.uniffi_slatedb_uniffi_fn_method_db_put_with_options(
			_pointer, FfiConverterBytesINSTANCE.Lower(key), FfiConverterBytesINSTANCE.Lower(value), FfiConverterPutOptionsINSTANCE.Lower(putOptions), FfiConverterWriteOptionsINSTANCE.Lower(writeOptions)),
		// pollFn
		func(handle C.uint64_t, continuation C.UniffiRustFutureContinuationCallback, data C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_poll_u64(handle, continuation, data)
		},
		// freeFn
		func(handle C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_free_u64(handle)
		},
	)

	if err == nil {
		return res, nil
	}

	return res, err
}

// Scans rows inside `range`.
func (_self *Db) Scan(varRange KeyRange) (*DbIterator, error) {
	_pointer := _self.ffiObject.incrementPointer("*Db")
	defer _self.ffiObject.decrementPointer()
	res, err := uniffiRustCallAsync[*Error](
		FfiConverterErrorINSTANCE,
		// completeFn
		func(handle C.uint64_t, status *C.RustCallStatus) C.uint64_t {
			res := C.ffi_slatedb_uniffi_rust_future_complete_u64(handle, status)
			return res
		},
		// liftFn
		func(ffi C.uint64_t) *DbIterator {
			return FfiConverterDbIteratorINSTANCE.Lift(ffi)
		},
		C.uniffi_slatedb_uniffi_fn_method_db_scan(
			_pointer, FfiConverterKeyRangeINSTANCE.Lower(varRange)),
		// pollFn
		func(handle C.uint64_t, continuation C.UniffiRustFutureContinuationCallback, data C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_poll_u64(handle, continuation, data)
		},
		// freeFn
		func(handle C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_free_u64(handle)
		},
	)

	if err == nil {
		return res, nil
	}

	return res, err
}

// Scans rows whose keys start with `prefix`, restricted to `subrange`.
func (_self *Db) ScanPrefix(prefix []byte, subrange KeyRange) (*DbIterator, error) {
	_pointer := _self.ffiObject.incrementPointer("*Db")
	defer _self.ffiObject.decrementPointer()
	res, err := uniffiRustCallAsync[*Error](
		FfiConverterErrorINSTANCE,
		// completeFn
		func(handle C.uint64_t, status *C.RustCallStatus) C.uint64_t {
			res := C.ffi_slatedb_uniffi_rust_future_complete_u64(handle, status)
			return res
		},
		// liftFn
		func(ffi C.uint64_t) *DbIterator {
			return FfiConverterDbIteratorINSTANCE.Lift(ffi)
		},
		C.uniffi_slatedb_uniffi_fn_method_db_scan_prefix(
			_pointer, FfiConverterBytesINSTANCE.Lower(prefix), FfiConverterKeyRangeINSTANCE.Lower(subrange)),
		// pollFn
		func(handle C.uint64_t, continuation C.UniffiRustFutureContinuationCallback, data C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_poll_u64(handle, continuation, data)
		},
		// freeFn
		func(handle C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_free_u64(handle)
		},
	)

	if err == nil {
		return res, nil
	}

	return res, err
}

// Scans rows whose keys start with `prefix`, restricted to `subrange`,
// using custom scan options.
func (_self *Db) ScanPrefixWithOptions(prefix []byte, subrange KeyRange, options ScanOptions) (*DbIterator, error) {
	_pointer := _self.ffiObject.incrementPointer("*Db")
	defer _self.ffiObject.decrementPointer()
	res, err := uniffiRustCallAsync[*Error](
		FfiConverterErrorINSTANCE,
		// completeFn
		func(handle C.uint64_t, status *C.RustCallStatus) C.uint64_t {
			res := C.ffi_slatedb_uniffi_rust_future_complete_u64(handle, status)
			return res
		},
		// liftFn
		func(ffi C.uint64_t) *DbIterator {
			return FfiConverterDbIteratorINSTANCE.Lift(ffi)
		},
		C.uniffi_slatedb_uniffi_fn_method_db_scan_prefix_with_options(
			_pointer, FfiConverterBytesINSTANCE.Lower(prefix), FfiConverterKeyRangeINSTANCE.Lower(subrange), FfiConverterScanOptionsINSTANCE.Lower(options)),
		// pollFn
		func(handle C.uint64_t, continuation C.UniffiRustFutureContinuationCallback, data C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_poll_u64(handle, continuation, data)
		},
		// freeFn
		func(handle C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_free_u64(handle)
		},
	)

	if err == nil {
		return res, nil
	}

	return res, err
}

// Scans rows inside `range` using custom scan options.
func (_self *Db) ScanWithOptions(varRange KeyRange, options ScanOptions) (*DbIterator, error) {
	_pointer := _self.ffiObject.incrementPointer("*Db")
	defer _self.ffiObject.decrementPointer()
	res, err := uniffiRustCallAsync[*Error](
		FfiConverterErrorINSTANCE,
		// completeFn
		func(handle C.uint64_t, status *C.RustCallStatus) C.uint64_t {
			res := C.ffi_slatedb_uniffi_rust_future_complete_u64(handle, status)
			return res
		},
		// liftFn
		func(ffi C.uint64_t) *DbIterator {
			return FfiConverterDbIteratorINSTANCE.Lift(ffi)
		},
		C.uniffi_slatedb_uniffi_fn_method_db_scan_with_options(
			_pointer, FfiConverterKeyRangeINSTANCE.Lower(varRange), FfiConverterScanOptionsINSTANCE.Lower(options)),
		// pollFn
		func(handle C.uint64_t, continuation C.UniffiRustFutureContinuationCallback, data C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_poll_u64(handle, continuation, data)
		},
		// freeFn
		func(handle C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_free_u64(handle)
		},
	)

	if err == nil {
		return res, nil
	}

	return res, err
}

// Flushes outstanding work and closes the database.
func (_self *Db) Shutdown() error {
	_pointer := _self.ffiObject.incrementPointer("*Db")
	defer _self.ffiObject.decrementPointer()
	_, err := uniffiRustCallAsync[*Error](
		FfiConverterErrorINSTANCE,
		// completeFn
		func(handle C.uint64_t, status *C.RustCallStatus) struct{} {
			C.ffi_slatedb_uniffi_rust_future_complete_void(handle, status)
			return struct{}{}
		},
		// liftFn
		func(_ struct{}) struct{} { return struct{}{} },
		C.uniffi_slatedb_uniffi_fn_method_db_shutdown(
			_pointer),
		// pollFn
		func(handle C.uint64_t, continuation C.UniffiRustFutureContinuationCallback, data C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_poll_void(handle, continuation, data)
		},
		// freeFn
		func(handle C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_free_void(handle)
		},
	)

	if err == nil {
		return nil
	}

	return err
}

// Performs the requested final flush and closes the database.
func (_self *Db) ShutdownWithOptions(options CloseOptions) error {
	_pointer := _self.ffiObject.incrementPointer("*Db")
	defer _self.ffiObject.decrementPointer()
	_, err := uniffiRustCallAsync[*Error](
		FfiConverterErrorINSTANCE,
		// completeFn
		func(handle C.uint64_t, status *C.RustCallStatus) struct{} {
			C.ffi_slatedb_uniffi_rust_future_complete_void(handle, status)
			return struct{}{}
		},
		// liftFn
		func(_ struct{}) struct{} { return struct{}{} },
		C.uniffi_slatedb_uniffi_fn_method_db_shutdown_with_options(
			_pointer, FfiConverterCloseOptionsINSTANCE.Lower(options)),
		// pollFn
		func(handle C.uint64_t, continuation C.UniffiRustFutureContinuationCallback, data C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_poll_void(handle, continuation, data)
		},
		// freeFn
		func(handle C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_free_void(handle)
		},
	)

	if err == nil {
		return nil
	}

	return err
}

// Creates a read-only snapshot representing a consistent point in time.
func (_self *Db) Snapshot() (*DbSnapshot, error) {
	_pointer := _self.ffiObject.incrementPointer("*Db")
	defer _self.ffiObject.decrementPointer()
	res, err := uniffiRustCallAsync[*Error](
		FfiConverterErrorINSTANCE,
		// completeFn
		func(handle C.uint64_t, status *C.RustCallStatus) C.uint64_t {
			res := C.ffi_slatedb_uniffi_rust_future_complete_u64(handle, status)
			return res
		},
		// liftFn
		func(ffi C.uint64_t) *DbSnapshot {
			return FfiConverterDbSnapshotINSTANCE.Lift(ffi)
		},
		C.uniffi_slatedb_uniffi_fn_method_db_snapshot(
			_pointer),
		// pollFn
		func(handle C.uint64_t, continuation C.UniffiRustFutureContinuationCallback, data C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_poll_u64(handle, continuation, data)
		},
		// freeFn
		func(handle C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_free_u64(handle)
		},
	)

	if err == nil {
		return res, nil
	}

	return res, err
}

// Returns the latest database status snapshot, including the segment
// prefixes (RFC-0024) live as of the snapshot (see [`DbStatus::segments`]).
func (_self *Db) Status() DbStatus {
	_pointer := _self.ffiObject.incrementPointer("*Db")
	defer _self.ffiObject.decrementPointer()
	return FfiConverterDbStatusINSTANCE.Lift(rustCall(func(_uniffiStatus *C.RustCallStatus) RustBufferI {
		return GoRustBuffer{
			inner: C.uniffi_slatedb_uniffi_fn_method_db_status(
				_pointer, _uniffiStatus),
		}
	}))
}

// Subscribes to durability and lifecycle changes.
func (_self *Db) Subscribe() *DbStatusSubscription {
	_pointer := _self.ffiObject.incrementPointer("*Db")
	defer _self.ffiObject.decrementPointer()
	return FfiConverterDbStatusSubscriptionINSTANCE.Lift(rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint64_t {
		return C.uniffi_slatedb_uniffi_fn_method_db_subscribe(
			_pointer, _uniffiStatus)
	}))
}

// Warms selected cache content for one SST.
//
// Returns `Err` on the first failing target. If no block cache is
// configured, or if the SST is not reachable from the current manifest,
// the call is a no-op that returns `Ok(())`.
func (_self *Db) WarmSst(sstId SsTableId, targets []CacheTarget) error {
	_pointer := _self.ffiObject.incrementPointer("*Db")
	defer _self.ffiObject.decrementPointer()
	_, err := uniffiRustCallAsync[*Error](
		FfiConverterErrorINSTANCE,
		// completeFn
		func(handle C.uint64_t, status *C.RustCallStatus) struct{} {
			C.ffi_slatedb_uniffi_rust_future_complete_void(handle, status)
			return struct{}{}
		},
		// liftFn
		func(_ struct{}) struct{} { return struct{}{} },
		C.uniffi_slatedb_uniffi_fn_method_db_warm_sst(
			_pointer, FfiConverterSsTableIdINSTANCE.Lower(sstId), FfiConverterSequenceCacheTargetINSTANCE.Lower(targets)),
		// pollFn
		func(handle C.uint64_t, continuation C.UniffiRustFutureContinuationCallback, data C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_poll_void(handle, continuation, data)
		},
		// freeFn
		func(handle C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_free_void(handle)
		},
	)

	if err == nil {
		return nil
	}

	return err
}

// Applies all operations in `batch` atomically.
//
// The provided batch is consumed and cannot be reused afterwards.
func (_self *Db) Write(batch *WriteBatch) (*WriteHandle, error) {
	_pointer := _self.ffiObject.incrementPointer("*Db")
	defer _self.ffiObject.decrementPointer()
	res, err := uniffiRustCallAsync[*Error](
		FfiConverterErrorINSTANCE,
		// completeFn
		func(handle C.uint64_t, status *C.RustCallStatus) C.uint64_t {
			res := C.ffi_slatedb_uniffi_rust_future_complete_u64(handle, status)
			return res
		},
		// liftFn
		func(ffi C.uint64_t) *WriteHandle {
			return FfiConverterWriteHandleINSTANCE.Lift(ffi)
		},
		C.uniffi_slatedb_uniffi_fn_method_db_write(
			_pointer, FfiConverterWriteBatchINSTANCE.Lower(batch)),
		// pollFn
		func(handle C.uint64_t, continuation C.UniffiRustFutureContinuationCallback, data C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_poll_u64(handle, continuation, data)
		},
		// freeFn
		func(handle C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_free_u64(handle)
		},
	)

	if err == nil {
		return res, nil
	}

	return res, err
}

// Applies all operations in `batch` atomically using custom write options.
//
// The provided batch is consumed and cannot be reused afterwards.
func (_self *Db) WriteWithOptions(batch *WriteBatch, options WriteOptions) (*WriteHandle, error) {
	_pointer := _self.ffiObject.incrementPointer("*Db")
	defer _self.ffiObject.decrementPointer()
	res, err := uniffiRustCallAsync[*Error](
		FfiConverterErrorINSTANCE,
		// completeFn
		func(handle C.uint64_t, status *C.RustCallStatus) C.uint64_t {
			res := C.ffi_slatedb_uniffi_rust_future_complete_u64(handle, status)
			return res
		},
		// liftFn
		func(ffi C.uint64_t) *WriteHandle {
			return FfiConverterWriteHandleINSTANCE.Lift(ffi)
		},
		C.uniffi_slatedb_uniffi_fn_method_db_write_with_options(
			_pointer, FfiConverterWriteBatchINSTANCE.Lower(batch), FfiConverterWriteOptionsINSTANCE.Lower(options)),
		// pollFn
		func(handle C.uint64_t, continuation C.UniffiRustFutureContinuationCallback, data C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_poll_u64(handle, continuation, data)
		},
		// freeFn
		func(handle C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_free_u64(handle)
		},
	)

	if err == nil {
		return res, nil
	}

	return res, err
}
func (object *Db) Destroy() {
	runtime.SetFinalizer(object, nil)
	object.ffiObject.destroy()
}

type FfiConverterDb struct{}

var FfiConverterDbINSTANCE = FfiConverterDb{}

func (c FfiConverterDb) Lift(handle C.uint64_t) *Db {
	result := &Db{
		newFfiObject(
			handle,
			func(handle C.uint64_t, status *C.RustCallStatus) C.uint64_t {
				return C.uniffi_slatedb_uniffi_fn_clone_db(handle, status)
			},
			func(handle C.uint64_t, status *C.RustCallStatus) {
				C.uniffi_slatedb_uniffi_fn_free_db(handle, status)
			},
		),
	}
	runtime.SetFinalizer(result, (*Db).Destroy)
	return result
}

func (c FfiConverterDb) Read(reader io.Reader) *Db {
	return c.Lift(C.uint64_t(readUint64(reader)))
}

func (c FfiConverterDb) Lower(value *Db) C.uint64_t {
	// TODO: this is bad - all synchronization from ObjectRuntime.go is discarded here,
	// because the handle will be decremented immediately after this function returns,
	// and someone will be left holding onto a non-locked handle.
	handle := value.ffiObject.incrementPointer("*Db")
	defer value.ffiObject.decrementPointer()
	return handle
}

func (c FfiConverterDb) Write(writer io.Writer, value *Db) {
	writeUint64(writer, uint64(c.Lower(value)))
}

func LiftFromExternalDb(handle uint64) *Db {
	return FfiConverterDbINSTANCE.Lift(C.uint64_t(handle))
}

func LowerToExternalDb(value *Db) uint64 {
	return uint64(FfiConverterDbINSTANCE.Lower(value))
}

type FfiDestroyerDb struct{}

func (_ FfiDestroyerDb) Destroy(value *Db) {
	value.Destroy()
}

// Builder for opening a writable [`crate::Db`].
//
// Builders are single-use: calling [`DbBuilder::build`] consumes the builder.
type DbBuilderInterface interface {
	// Opens the database and consumes this builder.
	Build() (*Db, error)
	// What the block cache keeps of the SSTs this database writes, on a
	// memtable flush and on a compaction's output.
	WithBlockCachePolicy(policy BlockCachePolicy) error
	// Transforms every SST block this database writes and reads, for
	// encryption at rest. A `DbReaderBuilder` of the database must carry the
	// same transform. The bindings run no standalone compactor or compaction
	// worker, so only this writer's embedded compactor rewrites the blocks;
	// `SlateDbWalReader` takes no transform, so it cannot read this
	// database's WAL.
	WithBlockTransformer(transformer BlockTransformer) error
	// Sets DB cache. `db_cache_id` isolates this database's entries from any other
	// `Db`/`DbReader` sharing the same cache; the caller is responsible for its
	// uniqueness and stability across reopens.
	WithDbCache(dbCache *DbCache, dbCacheId uint64) error
	// Disables the SST block and metadata cache.
	WithDbCacheDisabled() error
	// Sets the filter policies used for SST filter construction and evaluation.
	//
	// Pass an empty vec to disable filters entirely. When unset, the default
	// is a single bloom filter with 10 bits per key.
	WithFilterPolicies(policies []*FilterPolicy) error
	// Installs an application-defined merge operator.
	WithMergeOperator(mergeOperator MergeOperator) error
	// Installs an application-defined metrics recorder.
	WithMetricsRecorder(metricsRecorder MetricsRecorder) error
	// Sets the seed used for SlateDB's internal random number generation.
	WithSeed(seed uint64) error
	// Sets the segment extractor (RFC-0024). When configured, every write is
	// routed through the extractor and the database tracks per-segment LSM
	// state. The extractor must be configured at database creation time and
	// remain configured thereafter. Its name must remain stable; its
	// implementation may evolve only if it preserves routing for all existing
	// key schemas and keeps segment prefixes across schema versions an
	// antichain (no prefix may be a proper prefix of another).
	WithSegmentExtractor(extractor PrefixExtractor) error
	// Applies a [`crate::Settings`] object to the builder.
	WithSettings(settings *Settings) error
	// Sets the SSTable block size used for newly written tables.
	WithSstBlockSize(sstBlockSize SstBlockSize) error
	// Reads wall time from `clock` instead of the process clock. Every timer
	// follows it: TTL expiry, flush and poll ticks, the object-store retry
	// backoff and the flush timeout. On a frozen mock those wait until the
	// test advances the clock.
	WithSystemClock(clock *SystemClock) error
	// Uses a separate object store for WAL files.
	WithWalObjectStore(walObjectStore *ObjectStore) error
}

// Builder for opening a writable [`crate::Db`].
//
// Builders are single-use: calling [`DbBuilder::build`] consumes the builder.
type DbBuilder struct {
	ffiObject FfiObject
}

// Creates a new database builder for `path` in `object_store`.
func NewDbBuilder(path string, objectStore *ObjectStore) *DbBuilder {
	return FfiConverterDbBuilderINSTANCE.Lift(rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint64_t {
		return C.uniffi_slatedb_uniffi_fn_constructor_dbbuilder_new(FfiConverterStringINSTANCE.Lower(path), FfiConverterObjectStoreINSTANCE.Lower(objectStore), _uniffiStatus)
	}))
}

// Opens the database and consumes this builder.
func (_self *DbBuilder) Build() (*Db, error) {
	_pointer := _self.ffiObject.incrementPointer("*DbBuilder")
	defer _self.ffiObject.decrementPointer()
	res, err := uniffiRustCallAsync[*Error](
		FfiConverterErrorINSTANCE,
		// completeFn
		func(handle C.uint64_t, status *C.RustCallStatus) C.uint64_t {
			res := C.ffi_slatedb_uniffi_rust_future_complete_u64(handle, status)
			return res
		},
		// liftFn
		func(ffi C.uint64_t) *Db {
			return FfiConverterDbINSTANCE.Lift(ffi)
		},
		C.uniffi_slatedb_uniffi_fn_method_dbbuilder_build(
			_pointer),
		// pollFn
		func(handle C.uint64_t, continuation C.UniffiRustFutureContinuationCallback, data C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_poll_u64(handle, continuation, data)
		},
		// freeFn
		func(handle C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_free_u64(handle)
		},
	)

	if err == nil {
		return res, nil
	}

	return res, err
}

// What the block cache keeps of the SSTs this database writes, on a
// memtable flush and on a compaction's output.
func (_self *DbBuilder) WithBlockCachePolicy(policy BlockCachePolicy) error {
	_pointer := _self.ffiObject.incrementPointer("*DbBuilder")
	defer _self.ffiObject.decrementPointer()
	_, _uniffiErr := rustCallWithError[*Error](FfiConverterError{}, func(_uniffiStatus *C.RustCallStatus) bool {
		C.uniffi_slatedb_uniffi_fn_method_dbbuilder_with_block_cache_policy(
			_pointer, FfiConverterBlockCachePolicyINSTANCE.Lower(policy), _uniffiStatus)
		return false
	})
	return _uniffiErr.AsError()
}

// Transforms every SST block this database writes and reads, for
// encryption at rest. A `DbReaderBuilder` of the database must carry the
// same transform. The bindings run no standalone compactor or compaction
// worker, so only this writer's embedded compactor rewrites the blocks;
// `SlateDbWalReader` takes no transform, so it cannot read this
// database's WAL.
func (_self *DbBuilder) WithBlockTransformer(transformer BlockTransformer) error {
	_pointer := _self.ffiObject.incrementPointer("*DbBuilder")
	defer _self.ffiObject.decrementPointer()
	_, _uniffiErr := rustCallWithError[*Error](FfiConverterError{}, func(_uniffiStatus *C.RustCallStatus) bool {
		C.uniffi_slatedb_uniffi_fn_method_dbbuilder_with_block_transformer(
			_pointer, FfiConverterBlockTransformerINSTANCE.Lower(transformer), _uniffiStatus)
		return false
	})
	return _uniffiErr.AsError()
}

// Sets DB cache. `db_cache_id` isolates this database's entries from any other
// `Db`/`DbReader` sharing the same cache; the caller is responsible for its
// uniqueness and stability across reopens.
func (_self *DbBuilder) WithDbCache(dbCache *DbCache, dbCacheId uint64) error {
	_pointer := _self.ffiObject.incrementPointer("*DbBuilder")
	defer _self.ffiObject.decrementPointer()
	_, _uniffiErr := rustCallWithError[*Error](FfiConverterError{}, func(_uniffiStatus *C.RustCallStatus) bool {
		C.uniffi_slatedb_uniffi_fn_method_dbbuilder_with_db_cache(
			_pointer, FfiConverterDbCacheINSTANCE.Lower(dbCache), FfiConverterUint64INSTANCE.Lower(dbCacheId), _uniffiStatus)
		return false
	})
	return _uniffiErr.AsError()
}

// Disables the SST block and metadata cache.
func (_self *DbBuilder) WithDbCacheDisabled() error {
	_pointer := _self.ffiObject.incrementPointer("*DbBuilder")
	defer _self.ffiObject.decrementPointer()
	_, _uniffiErr := rustCallWithError[*Error](FfiConverterError{}, func(_uniffiStatus *C.RustCallStatus) bool {
		C.uniffi_slatedb_uniffi_fn_method_dbbuilder_with_db_cache_disabled(
			_pointer, _uniffiStatus)
		return false
	})
	return _uniffiErr.AsError()
}

// Sets the filter policies used for SST filter construction and evaluation.
//
// Pass an empty vec to disable filters entirely. When unset, the default
// is a single bloom filter with 10 bits per key.
func (_self *DbBuilder) WithFilterPolicies(policies []*FilterPolicy) error {
	_pointer := _self.ffiObject.incrementPointer("*DbBuilder")
	defer _self.ffiObject.decrementPointer()
	_, _uniffiErr := rustCallWithError[*Error](FfiConverterError{}, func(_uniffiStatus *C.RustCallStatus) bool {
		C.uniffi_slatedb_uniffi_fn_method_dbbuilder_with_filter_policies(
			_pointer, FfiConverterSequenceFilterPolicyINSTANCE.Lower(policies), _uniffiStatus)
		return false
	})
	return _uniffiErr.AsError()
}

// Installs an application-defined merge operator.
func (_self *DbBuilder) WithMergeOperator(mergeOperator MergeOperator) error {
	_pointer := _self.ffiObject.incrementPointer("*DbBuilder")
	defer _self.ffiObject.decrementPointer()
	_, _uniffiErr := rustCallWithError[*Error](FfiConverterError{}, func(_uniffiStatus *C.RustCallStatus) bool {
		C.uniffi_slatedb_uniffi_fn_method_dbbuilder_with_merge_operator(
			_pointer, FfiConverterMergeOperatorINSTANCE.Lower(mergeOperator), _uniffiStatus)
		return false
	})
	return _uniffiErr.AsError()
}

// Installs an application-defined metrics recorder.
func (_self *DbBuilder) WithMetricsRecorder(metricsRecorder MetricsRecorder) error {
	_pointer := _self.ffiObject.incrementPointer("*DbBuilder")
	defer _self.ffiObject.decrementPointer()
	_, _uniffiErr := rustCallWithError[*Error](FfiConverterError{}, func(_uniffiStatus *C.RustCallStatus) bool {
		C.uniffi_slatedb_uniffi_fn_method_dbbuilder_with_metrics_recorder(
			_pointer, FfiConverterMetricsRecorderINSTANCE.Lower(metricsRecorder), _uniffiStatus)
		return false
	})
	return _uniffiErr.AsError()
}

// Sets the seed used for SlateDB's internal random number generation.
func (_self *DbBuilder) WithSeed(seed uint64) error {
	_pointer := _self.ffiObject.incrementPointer("*DbBuilder")
	defer _self.ffiObject.decrementPointer()
	_, _uniffiErr := rustCallWithError[*Error](FfiConverterError{}, func(_uniffiStatus *C.RustCallStatus) bool {
		C.uniffi_slatedb_uniffi_fn_method_dbbuilder_with_seed(
			_pointer, FfiConverterUint64INSTANCE.Lower(seed), _uniffiStatus)
		return false
	})
	return _uniffiErr.AsError()
}

// Sets the segment extractor (RFC-0024). When configured, every write is
// routed through the extractor and the database tracks per-segment LSM
// state. The extractor must be configured at database creation time and
// remain configured thereafter. Its name must remain stable; its
// implementation may evolve only if it preserves routing for all existing
// key schemas and keeps segment prefixes across schema versions an
// antichain (no prefix may be a proper prefix of another).
func (_self *DbBuilder) WithSegmentExtractor(extractor PrefixExtractor) error {
	_pointer := _self.ffiObject.incrementPointer("*DbBuilder")
	defer _self.ffiObject.decrementPointer()
	_, _uniffiErr := rustCallWithError[*Error](FfiConverterError{}, func(_uniffiStatus *C.RustCallStatus) bool {
		C.uniffi_slatedb_uniffi_fn_method_dbbuilder_with_segment_extractor(
			_pointer, FfiConverterPrefixExtractorINSTANCE.Lower(extractor), _uniffiStatus)
		return false
	})
	return _uniffiErr.AsError()
}

// Applies a [`crate::Settings`] object to the builder.
func (_self *DbBuilder) WithSettings(settings *Settings) error {
	_pointer := _self.ffiObject.incrementPointer("*DbBuilder")
	defer _self.ffiObject.decrementPointer()
	_, _uniffiErr := rustCallWithError[*Error](FfiConverterError{}, func(_uniffiStatus *C.RustCallStatus) bool {
		C.uniffi_slatedb_uniffi_fn_method_dbbuilder_with_settings(
			_pointer, FfiConverterSettingsINSTANCE.Lower(settings), _uniffiStatus)
		return false
	})
	return _uniffiErr.AsError()
}

// Sets the SSTable block size used for newly written tables.
func (_self *DbBuilder) WithSstBlockSize(sstBlockSize SstBlockSize) error {
	_pointer := _self.ffiObject.incrementPointer("*DbBuilder")
	defer _self.ffiObject.decrementPointer()
	_, _uniffiErr := rustCallWithError[*Error](FfiConverterError{}, func(_uniffiStatus *C.RustCallStatus) bool {
		C.uniffi_slatedb_uniffi_fn_method_dbbuilder_with_sst_block_size(
			_pointer, FfiConverterSstBlockSizeINSTANCE.Lower(sstBlockSize), _uniffiStatus)
		return false
	})
	return _uniffiErr.AsError()
}

// Reads wall time from `clock` instead of the process clock. Every timer
// follows it: TTL expiry, flush and poll ticks, the object-store retry
// backoff and the flush timeout. On a frozen mock those wait until the
// test advances the clock.
func (_self *DbBuilder) WithSystemClock(clock *SystemClock) error {
	_pointer := _self.ffiObject.incrementPointer("*DbBuilder")
	defer _self.ffiObject.decrementPointer()
	_, _uniffiErr := rustCallWithError[*Error](FfiConverterError{}, func(_uniffiStatus *C.RustCallStatus) bool {
		C.uniffi_slatedb_uniffi_fn_method_dbbuilder_with_system_clock(
			_pointer, FfiConverterSystemClockINSTANCE.Lower(clock), _uniffiStatus)
		return false
	})
	return _uniffiErr.AsError()
}

// Uses a separate object store for WAL files.
func (_self *DbBuilder) WithWalObjectStore(walObjectStore *ObjectStore) error {
	_pointer := _self.ffiObject.incrementPointer("*DbBuilder")
	defer _self.ffiObject.decrementPointer()
	_, _uniffiErr := rustCallWithError[*Error](FfiConverterError{}, func(_uniffiStatus *C.RustCallStatus) bool {
		C.uniffi_slatedb_uniffi_fn_method_dbbuilder_with_wal_object_store(
			_pointer, FfiConverterObjectStoreINSTANCE.Lower(walObjectStore), _uniffiStatus)
		return false
	})
	return _uniffiErr.AsError()
}
func (object *DbBuilder) Destroy() {
	runtime.SetFinalizer(object, nil)
	object.ffiObject.destroy()
}

type FfiConverterDbBuilder struct{}

var FfiConverterDbBuilderINSTANCE = FfiConverterDbBuilder{}

func (c FfiConverterDbBuilder) Lift(handle C.uint64_t) *DbBuilder {
	result := &DbBuilder{
		newFfiObject(
			handle,
			func(handle C.uint64_t, status *C.RustCallStatus) C.uint64_t {
				return C.uniffi_slatedb_uniffi_fn_clone_dbbuilder(handle, status)
			},
			func(handle C.uint64_t, status *C.RustCallStatus) {
				C.uniffi_slatedb_uniffi_fn_free_dbbuilder(handle, status)
			},
		),
	}
	runtime.SetFinalizer(result, (*DbBuilder).Destroy)
	return result
}

func (c FfiConverterDbBuilder) Read(reader io.Reader) *DbBuilder {
	return c.Lift(C.uint64_t(readUint64(reader)))
}

func (c FfiConverterDbBuilder) Lower(value *DbBuilder) C.uint64_t {
	// TODO: this is bad - all synchronization from ObjectRuntime.go is discarded here,
	// because the handle will be decremented immediately after this function returns,
	// and someone will be left holding onto a non-locked handle.
	handle := value.ffiObject.incrementPointer("*DbBuilder")
	defer value.ffiObject.decrementPointer()
	return handle
}

func (c FfiConverterDbBuilder) Write(writer io.Writer, value *DbBuilder) {
	writeUint64(writer, uint64(c.Lower(value)))
}

func LiftFromExternalDbBuilder(handle uint64) *DbBuilder {
	return FfiConverterDbBuilderINSTANCE.Lift(C.uint64_t(handle))
}

func LowerToExternalDbBuilder(value *DbBuilder) uint64 {
	return uint64(FfiConverterDbBuilderINSTANCE.Lower(value))
}

type FfiDestroyerDbBuilder struct{}

func (_ FfiDestroyerDbBuilder) Destroy(value *DbBuilder) {
	value.Destroy()
}

// Database cache used to store blocks in memory, and optionally on local disk.
type DbCacheInterface interface {
	// Closes the cache. A hybrid cache first writes its memory tier to disk.
	//
	// `Db` and `DbReader` do not close a cache that you give to their builders. Shut down each
	// `Db` and `DbReader` that uses the cache before you call this method.
	Shutdown() error
}

// Database cache used to store blocks in memory, and optionally on local disk.
type DbCache struct {
	ffiObject FfiObject
}

// Creates a new Foyer based DB cache.
func DbCacheNewFoyerCache(options FoyerCacheOptions) (*DbCache, error) {
	_uniffiRV, _uniffiErr := rustCallWithError[*Error](FfiConverterError{}, func(_uniffiStatus *C.RustCallStatus) C.uint64_t {
		return C.uniffi_slatedb_uniffi_fn_constructor_dbcache_new_foyer_cache(FfiConverterFoyerCacheOptionsINSTANCE.Lower(options), _uniffiStatus)
	})
	if _uniffiErr != nil {
		var _uniffiDefaultValue *DbCache
		return _uniffiDefaultValue, _uniffiErr
	} else {
		return FfiConverterDbCacheINSTANCE.Lift(_uniffiRV), nil
	}
}

// Creates a new Foyer based DB cache with a memory tier and a disk tier. Loads the entries
// that an earlier cache left in `disk_path`.
//
// Call `shutdown` to keep the entries of the memory tier for the next cache.
func DbCacheNewFoyerHybridCache(options FoyerHybridCacheOptions) (*DbCache, error) {
	res, err := uniffiRustCallAsync[*Error](
		FfiConverterErrorINSTANCE,
		// completeFn
		func(handle C.uint64_t, status *C.RustCallStatus) C.uint64_t {
			res := C.ffi_slatedb_uniffi_rust_future_complete_u64(handle, status)
			return res
		},
		// liftFn
		func(ffi C.uint64_t) *DbCache {
			return FfiConverterDbCacheINSTANCE.Lift(ffi)
		},
		C.uniffi_slatedb_uniffi_fn_constructor_dbcache_new_foyer_hybrid_cache(FfiConverterFoyerHybridCacheOptionsINSTANCE.Lower(options)),
		// pollFn
		func(handle C.uint64_t, continuation C.UniffiRustFutureContinuationCallback, data C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_poll_u64(handle, continuation, data)
		},
		// freeFn
		func(handle C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_free_u64(handle)
		},
	)

	if err == nil {
		return res, nil
	}

	return res, err
}

// Creates a new Moka based DB cache.
func DbCacheNewMokaCache(options MokaCacheOptions) (*DbCache, error) {
	_uniffiRV, _uniffiErr := rustCallWithError[*Error](FfiConverterError{}, func(_uniffiStatus *C.RustCallStatus) C.uint64_t {
		return C.uniffi_slatedb_uniffi_fn_constructor_dbcache_new_moka_cache(FfiConverterMokaCacheOptionsINSTANCE.Lower(options), _uniffiStatus)
	})
	if _uniffiErr != nil {
		var _uniffiDefaultValue *DbCache
		return _uniffiDefaultValue, _uniffiErr
	} else {
		return FfiConverterDbCacheINSTANCE.Lift(_uniffiRV), nil
	}
}

// Creates a new split cache with separate block and metadata capacities.
func DbCacheNewSplitCache(blockCache *DbCache, metaCache *DbCache) (*DbCache, error) {
	_uniffiRV, _uniffiErr := rustCallWithError[*Error](FfiConverterError{}, func(_uniffiStatus *C.RustCallStatus) C.uint64_t {
		return C.uniffi_slatedb_uniffi_fn_constructor_dbcache_new_split_cache(FfiConverterDbCacheINSTANCE.Lower(blockCache), FfiConverterDbCacheINSTANCE.Lower(metaCache), _uniffiStatus)
	})
	if _uniffiErr != nil {
		var _uniffiDefaultValue *DbCache
		return _uniffiDefaultValue, _uniffiErr
	} else {
		return FfiConverterDbCacheINSTANCE.Lift(_uniffiRV), nil
	}
}

// Closes the cache. A hybrid cache first writes its memory tier to disk.
//
// `Db` and `DbReader` do not close a cache that you give to their builders. Shut down each
// `Db` and `DbReader` that uses the cache before you call this method.
func (_self *DbCache) Shutdown() error {
	_pointer := _self.ffiObject.incrementPointer("*DbCache")
	defer _self.ffiObject.decrementPointer()
	_, err := uniffiRustCallAsync[*Error](
		FfiConverterErrorINSTANCE,
		// completeFn
		func(handle C.uint64_t, status *C.RustCallStatus) struct{} {
			C.ffi_slatedb_uniffi_rust_future_complete_void(handle, status)
			return struct{}{}
		},
		// liftFn
		func(_ struct{}) struct{} { return struct{}{} },
		C.uniffi_slatedb_uniffi_fn_method_dbcache_shutdown(
			_pointer),
		// pollFn
		func(handle C.uint64_t, continuation C.UniffiRustFutureContinuationCallback, data C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_poll_void(handle, continuation, data)
		},
		// freeFn
		func(handle C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_free_void(handle)
		},
	)

	if err == nil {
		return nil
	}

	return err
}
func (object *DbCache) Destroy() {
	runtime.SetFinalizer(object, nil)
	object.ffiObject.destroy()
}

type FfiConverterDbCache struct{}

var FfiConverterDbCacheINSTANCE = FfiConverterDbCache{}

func (c FfiConverterDbCache) Lift(handle C.uint64_t) *DbCache {
	result := &DbCache{
		newFfiObject(
			handle,
			func(handle C.uint64_t, status *C.RustCallStatus) C.uint64_t {
				return C.uniffi_slatedb_uniffi_fn_clone_dbcache(handle, status)
			},
			func(handle C.uint64_t, status *C.RustCallStatus) {
				C.uniffi_slatedb_uniffi_fn_free_dbcache(handle, status)
			},
		),
	}
	runtime.SetFinalizer(result, (*DbCache).Destroy)
	return result
}

func (c FfiConverterDbCache) Read(reader io.Reader) *DbCache {
	return c.Lift(C.uint64_t(readUint64(reader)))
}

func (c FfiConverterDbCache) Lower(value *DbCache) C.uint64_t {
	// TODO: this is bad - all synchronization from ObjectRuntime.go is discarded here,
	// because the handle will be decremented immediately after this function returns,
	// and someone will be left holding onto a non-locked handle.
	handle := value.ffiObject.incrementPointer("*DbCache")
	defer value.ffiObject.decrementPointer()
	return handle
}

func (c FfiConverterDbCache) Write(writer io.Writer, value *DbCache) {
	writeUint64(writer, uint64(c.Lower(value)))
}

func LiftFromExternalDbCache(handle uint64) *DbCache {
	return FfiConverterDbCacheINSTANCE.Lift(C.uint64_t(handle))
}

func LowerToExternalDbCache(value *DbCache) uint64 {
	return uint64(FfiConverterDbCacheINSTANCE.Lower(value))
}

type FfiDestroyerDbCache struct{}

func (_ FfiDestroyerDbCache) Destroy(value *DbCache) {
	value.Destroy()
}

// Async iterator returned by scan APIs.
type DbIteratorInterface interface {
	// Returns the next key/value pair from the iterator.
	Next() (*KeyValue, error)
	// Returns up to `max` key/value pairs from the iterator in one call.
	//
	// Locks the iterator once and pulls rows until it yields `max` items or the
	// iterator is exhausted. A returned vector shorter than `max` (including an
	// empty vector) means the iterator is exhausted. `max == 0` returns an empty
	// vector without advancing.
	//
	// This exists so that callers crossing a foreign-function boundary can drain
	// a scan with one call per batch instead of one call per row.
	NextBatch(max uint32) ([]KeyValue, error)
	// Seeks the iterator to the first entry at or after `key`.
	Seek(key []byte) error
}

// Async iterator returned by scan APIs.
type DbIterator struct {
	ffiObject FfiObject
}

// Returns the next key/value pair from the iterator.
func (_self *DbIterator) Next() (*KeyValue, error) {
	_pointer := _self.ffiObject.incrementPointer("*DbIterator")
	defer _self.ffiObject.decrementPointer()
	res, err := uniffiRustCallAsync[*Error](
		FfiConverterErrorINSTANCE,
		// completeFn
		func(handle C.uint64_t, status *C.RustCallStatus) RustBufferI {
			res := C.ffi_slatedb_uniffi_rust_future_complete_rust_buffer(handle, status)
			return GoRustBuffer{
				inner: res,
			}
		},
		// liftFn
		func(ffi RustBufferI) *KeyValue {
			return FfiConverterOptionalKeyValueINSTANCE.Lift(ffi)
		},
		C.uniffi_slatedb_uniffi_fn_method_dbiterator_next(
			_pointer),
		// pollFn
		func(handle C.uint64_t, continuation C.UniffiRustFutureContinuationCallback, data C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_poll_rust_buffer(handle, continuation, data)
		},
		// freeFn
		func(handle C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_free_rust_buffer(handle)
		},
	)

	if err == nil {
		return res, nil
	}

	return res, err
}

// Returns up to `max` key/value pairs from the iterator in one call.
//
// Locks the iterator once and pulls rows until it yields `max` items or the
// iterator is exhausted. A returned vector shorter than `max` (including an
// empty vector) means the iterator is exhausted. `max == 0` returns an empty
// vector without advancing.
//
// This exists so that callers crossing a foreign-function boundary can drain
// a scan with one call per batch instead of one call per row.
func (_self *DbIterator) NextBatch(max uint32) ([]KeyValue, error) {
	_pointer := _self.ffiObject.incrementPointer("*DbIterator")
	defer _self.ffiObject.decrementPointer()
	res, err := uniffiRustCallAsync[*Error](
		FfiConverterErrorINSTANCE,
		// completeFn
		func(handle C.uint64_t, status *C.RustCallStatus) RustBufferI {
			res := C.ffi_slatedb_uniffi_rust_future_complete_rust_buffer(handle, status)
			return GoRustBuffer{
				inner: res,
			}
		},
		// liftFn
		func(ffi RustBufferI) []KeyValue {
			return FfiConverterSequenceKeyValueINSTANCE.Lift(ffi)
		},
		C.uniffi_slatedb_uniffi_fn_method_dbiterator_next_batch(
			_pointer, FfiConverterUint32INSTANCE.Lower(max)),
		// pollFn
		func(handle C.uint64_t, continuation C.UniffiRustFutureContinuationCallback, data C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_poll_rust_buffer(handle, continuation, data)
		},
		// freeFn
		func(handle C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_free_rust_buffer(handle)
		},
	)

	if err == nil {
		return res, nil
	}

	return res, err
}

// Seeks the iterator to the first entry at or after `key`.
func (_self *DbIterator) Seek(key []byte) error {
	_pointer := _self.ffiObject.incrementPointer("*DbIterator")
	defer _self.ffiObject.decrementPointer()
	_, err := uniffiRustCallAsync[*Error](
		FfiConverterErrorINSTANCE,
		// completeFn
		func(handle C.uint64_t, status *C.RustCallStatus) struct{} {
			C.ffi_slatedb_uniffi_rust_future_complete_void(handle, status)
			return struct{}{}
		},
		// liftFn
		func(_ struct{}) struct{} { return struct{}{} },
		C.uniffi_slatedb_uniffi_fn_method_dbiterator_seek(
			_pointer, FfiConverterBytesINSTANCE.Lower(key)),
		// pollFn
		func(handle C.uint64_t, continuation C.UniffiRustFutureContinuationCallback, data C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_poll_void(handle, continuation, data)
		},
		// freeFn
		func(handle C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_free_void(handle)
		},
	)

	if err == nil {
		return nil
	}

	return err
}
func (object *DbIterator) Destroy() {
	runtime.SetFinalizer(object, nil)
	object.ffiObject.destroy()
}

type FfiConverterDbIterator struct{}

var FfiConverterDbIteratorINSTANCE = FfiConverterDbIterator{}

func (c FfiConverterDbIterator) Lift(handle C.uint64_t) *DbIterator {
	result := &DbIterator{
		newFfiObject(
			handle,
			func(handle C.uint64_t, status *C.RustCallStatus) C.uint64_t {
				return C.uniffi_slatedb_uniffi_fn_clone_dbiterator(handle, status)
			},
			func(handle C.uint64_t, status *C.RustCallStatus) {
				C.uniffi_slatedb_uniffi_fn_free_dbiterator(handle, status)
			},
		),
	}
	runtime.SetFinalizer(result, (*DbIterator).Destroy)
	return result
}

func (c FfiConverterDbIterator) Read(reader io.Reader) *DbIterator {
	return c.Lift(C.uint64_t(readUint64(reader)))
}

func (c FfiConverterDbIterator) Lower(value *DbIterator) C.uint64_t {
	// TODO: this is bad - all synchronization from ObjectRuntime.go is discarded here,
	// because the handle will be decremented immediately after this function returns,
	// and someone will be left holding onto a non-locked handle.
	handle := value.ffiObject.incrementPointer("*DbIterator")
	defer value.ffiObject.decrementPointer()
	return handle
}

func (c FfiConverterDbIterator) Write(writer io.Writer, value *DbIterator) {
	writeUint64(writer, uint64(c.Lower(value)))
}

func LiftFromExternalDbIterator(handle uint64) *DbIterator {
	return FfiConverterDbIteratorINSTANCE.Lift(C.uint64_t(handle))
}

func LowerToExternalDbIterator(value *DbIterator) uint64 {
	return uint64(FfiConverterDbIteratorINSTANCE.Lower(value))
}

type FfiDestroyerDbIterator struct{}

func (_ FfiDestroyerDbIterator) Destroy(value *DbIterator) {
	value.Destroy()
}

// Read-only database handle opened by [`crate::DbReaderBuilder`].
type DbReaderInterface interface {
	// Best-effort eviction of block-cache entries for one SST.
	//
	// If no block cache is configured, or if the SST is not reachable from
	// the current manifest, the call is a no-op that returns `Ok(())`.
	EvictCachedSst(sstId SsTableId) error
	// Sends this reader's cached data to disk.
	//
	// This moves data for this instance's scope id from memory to disk.
	// It frees memory now, and protects the data from an ungraceful
	// process exit later. A later instance with the same scope id can
	// read the data back from disk.
	//
	// This affects the whole scope, not only this instance's own reads
	// and writes. If another instance uses the same scope id, this call
	// also flushes that instance's data.
	//
	// Does nothing if no block cache is set, or if the cache has no disk
	// storage.
	FlushCacheToDisk() error
	// Reads the current value for `key`.
	Get(key []byte) (*[]byte, error)
	// Reads the current row version for `key`, including metadata.
	GetKeyValue(key []byte) (*KeyValue, error)
	// Reads the current row version for `key` using custom read options.
	GetKeyValueWithOptions(key []byte, options ReadOptions) (*KeyValue, error)
	// Reads the current value for `key` using custom read options.
	GetWithOptions(key []byte, options ReadOptions) (*[]byte, error)
	// Scans rows inside `range`.
	Scan(varRange KeyRange) (*DbIterator, error)
	// Scans rows whose keys start with `prefix`, restricted to `subrange`.
	ScanPrefix(prefix []byte, subrange KeyRange) (*DbIterator, error)
	// Scans rows whose keys start with `prefix`, restricted to `subrange`,
	// using custom scan options.
	ScanPrefixWithOptions(prefix []byte, subrange KeyRange, options ScanOptions) (*DbIterator, error)
	// Scans rows inside `range` using custom scan options.
	ScanWithOptions(varRange KeyRange, options ScanOptions) (*DbIterator, error)
	// Closes the reader.
	Shutdown() error
	// Returns the latest reader status snapshot.
	Status() DbStatus
	// Subscribes to durability and lifecycle changes.
	Subscribe() *DbStatusSubscription
	// Warms selected cache content for one SST.
	//
	// Returns `Err` on the first failing target. If no block cache is
	// configured, or if the SST is not reachable from the current manifest,
	// the call is a no-op that returns `Ok(())`.
	WarmSst(sstId SsTableId, targets []CacheTarget) error
}

// Read-only database handle opened by [`crate::DbReaderBuilder`].
type DbReader struct {
	ffiObject FfiObject
}

// Best-effort eviction of block-cache entries for one SST.
//
// If no block cache is configured, or if the SST is not reachable from
// the current manifest, the call is a no-op that returns `Ok(())`.
func (_self *DbReader) EvictCachedSst(sstId SsTableId) error {
	_pointer := _self.ffiObject.incrementPointer("*DbReader")
	defer _self.ffiObject.decrementPointer()
	_, err := uniffiRustCallAsync[*Error](
		FfiConverterErrorINSTANCE,
		// completeFn
		func(handle C.uint64_t, status *C.RustCallStatus) struct{} {
			C.ffi_slatedb_uniffi_rust_future_complete_void(handle, status)
			return struct{}{}
		},
		// liftFn
		func(_ struct{}) struct{} { return struct{}{} },
		C.uniffi_slatedb_uniffi_fn_method_dbreader_evict_cached_sst(
			_pointer, FfiConverterSsTableIdINSTANCE.Lower(sstId)),
		// pollFn
		func(handle C.uint64_t, continuation C.UniffiRustFutureContinuationCallback, data C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_poll_void(handle, continuation, data)
		},
		// freeFn
		func(handle C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_free_void(handle)
		},
	)

	if err == nil {
		return nil
	}

	return err
}

// Sends this reader's cached data to disk.
//
// This moves data for this instance's scope id from memory to disk.
// It frees memory now, and protects the data from an ungraceful
// process exit later. A later instance with the same scope id can
// read the data back from disk.
//
// This affects the whole scope, not only this instance's own reads
// and writes. If another instance uses the same scope id, this call
// also flushes that instance's data.
//
// Does nothing if no block cache is set, or if the cache has no disk
// storage.
func (_self *DbReader) FlushCacheToDisk() error {
	_pointer := _self.ffiObject.incrementPointer("*DbReader")
	defer _self.ffiObject.decrementPointer()
	_, err := uniffiRustCallAsync[*Error](
		FfiConverterErrorINSTANCE,
		// completeFn
		func(handle C.uint64_t, status *C.RustCallStatus) struct{} {
			C.ffi_slatedb_uniffi_rust_future_complete_void(handle, status)
			return struct{}{}
		},
		// liftFn
		func(_ struct{}) struct{} { return struct{}{} },
		C.uniffi_slatedb_uniffi_fn_method_dbreader_flush_cache_to_disk(
			_pointer),
		// pollFn
		func(handle C.uint64_t, continuation C.UniffiRustFutureContinuationCallback, data C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_poll_void(handle, continuation, data)
		},
		// freeFn
		func(handle C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_free_void(handle)
		},
	)

	if err == nil {
		return nil
	}

	return err
}

// Reads the current value for `key`.
func (_self *DbReader) Get(key []byte) (*[]byte, error) {
	_pointer := _self.ffiObject.incrementPointer("*DbReader")
	defer _self.ffiObject.decrementPointer()
	res, err := uniffiRustCallAsync[*Error](
		FfiConverterErrorINSTANCE,
		// completeFn
		func(handle C.uint64_t, status *C.RustCallStatus) RustBufferI {
			res := C.ffi_slatedb_uniffi_rust_future_complete_rust_buffer(handle, status)
			return GoRustBuffer{
				inner: res,
			}
		},
		// liftFn
		func(ffi RustBufferI) *[]byte {
			return FfiConverterOptionalBytesINSTANCE.Lift(ffi)
		},
		C.uniffi_slatedb_uniffi_fn_method_dbreader_get(
			_pointer, FfiConverterBytesINSTANCE.Lower(key)),
		// pollFn
		func(handle C.uint64_t, continuation C.UniffiRustFutureContinuationCallback, data C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_poll_rust_buffer(handle, continuation, data)
		},
		// freeFn
		func(handle C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_free_rust_buffer(handle)
		},
	)

	if err == nil {
		return res, nil
	}

	return res, err
}

// Reads the current row version for `key`, including metadata.
func (_self *DbReader) GetKeyValue(key []byte) (*KeyValue, error) {
	_pointer := _self.ffiObject.incrementPointer("*DbReader")
	defer _self.ffiObject.decrementPointer()
	res, err := uniffiRustCallAsync[*Error](
		FfiConverterErrorINSTANCE,
		// completeFn
		func(handle C.uint64_t, status *C.RustCallStatus) RustBufferI {
			res := C.ffi_slatedb_uniffi_rust_future_complete_rust_buffer(handle, status)
			return GoRustBuffer{
				inner: res,
			}
		},
		// liftFn
		func(ffi RustBufferI) *KeyValue {
			return FfiConverterOptionalKeyValueINSTANCE.Lift(ffi)
		},
		C.uniffi_slatedb_uniffi_fn_method_dbreader_get_key_value(
			_pointer, FfiConverterBytesINSTANCE.Lower(key)),
		// pollFn
		func(handle C.uint64_t, continuation C.UniffiRustFutureContinuationCallback, data C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_poll_rust_buffer(handle, continuation, data)
		},
		// freeFn
		func(handle C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_free_rust_buffer(handle)
		},
	)

	if err == nil {
		return res, nil
	}

	return res, err
}

// Reads the current row version for `key` using custom read options.
func (_self *DbReader) GetKeyValueWithOptions(key []byte, options ReadOptions) (*KeyValue, error) {
	_pointer := _self.ffiObject.incrementPointer("*DbReader")
	defer _self.ffiObject.decrementPointer()
	res, err := uniffiRustCallAsync[*Error](
		FfiConverterErrorINSTANCE,
		// completeFn
		func(handle C.uint64_t, status *C.RustCallStatus) RustBufferI {
			res := C.ffi_slatedb_uniffi_rust_future_complete_rust_buffer(handle, status)
			return GoRustBuffer{
				inner: res,
			}
		},
		// liftFn
		func(ffi RustBufferI) *KeyValue {
			return FfiConverterOptionalKeyValueINSTANCE.Lift(ffi)
		},
		C.uniffi_slatedb_uniffi_fn_method_dbreader_get_key_value_with_options(
			_pointer, FfiConverterBytesINSTANCE.Lower(key), FfiConverterReadOptionsINSTANCE.Lower(options)),
		// pollFn
		func(handle C.uint64_t, continuation C.UniffiRustFutureContinuationCallback, data C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_poll_rust_buffer(handle, continuation, data)
		},
		// freeFn
		func(handle C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_free_rust_buffer(handle)
		},
	)

	if err == nil {
		return res, nil
	}

	return res, err
}

// Reads the current value for `key` using custom read options.
func (_self *DbReader) GetWithOptions(key []byte, options ReadOptions) (*[]byte, error) {
	_pointer := _self.ffiObject.incrementPointer("*DbReader")
	defer _self.ffiObject.decrementPointer()
	res, err := uniffiRustCallAsync[*Error](
		FfiConverterErrorINSTANCE,
		// completeFn
		func(handle C.uint64_t, status *C.RustCallStatus) RustBufferI {
			res := C.ffi_slatedb_uniffi_rust_future_complete_rust_buffer(handle, status)
			return GoRustBuffer{
				inner: res,
			}
		},
		// liftFn
		func(ffi RustBufferI) *[]byte {
			return FfiConverterOptionalBytesINSTANCE.Lift(ffi)
		},
		C.uniffi_slatedb_uniffi_fn_method_dbreader_get_with_options(
			_pointer, FfiConverterBytesINSTANCE.Lower(key), FfiConverterReadOptionsINSTANCE.Lower(options)),
		// pollFn
		func(handle C.uint64_t, continuation C.UniffiRustFutureContinuationCallback, data C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_poll_rust_buffer(handle, continuation, data)
		},
		// freeFn
		func(handle C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_free_rust_buffer(handle)
		},
	)

	if err == nil {
		return res, nil
	}

	return res, err
}

// Scans rows inside `range`.
func (_self *DbReader) Scan(varRange KeyRange) (*DbIterator, error) {
	_pointer := _self.ffiObject.incrementPointer("*DbReader")
	defer _self.ffiObject.decrementPointer()
	res, err := uniffiRustCallAsync[*Error](
		FfiConverterErrorINSTANCE,
		// completeFn
		func(handle C.uint64_t, status *C.RustCallStatus) C.uint64_t {
			res := C.ffi_slatedb_uniffi_rust_future_complete_u64(handle, status)
			return res
		},
		// liftFn
		func(ffi C.uint64_t) *DbIterator {
			return FfiConverterDbIteratorINSTANCE.Lift(ffi)
		},
		C.uniffi_slatedb_uniffi_fn_method_dbreader_scan(
			_pointer, FfiConverterKeyRangeINSTANCE.Lower(varRange)),
		// pollFn
		func(handle C.uint64_t, continuation C.UniffiRustFutureContinuationCallback, data C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_poll_u64(handle, continuation, data)
		},
		// freeFn
		func(handle C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_free_u64(handle)
		},
	)

	if err == nil {
		return res, nil
	}

	return res, err
}

// Scans rows whose keys start with `prefix`, restricted to `subrange`.
func (_self *DbReader) ScanPrefix(prefix []byte, subrange KeyRange) (*DbIterator, error) {
	_pointer := _self.ffiObject.incrementPointer("*DbReader")
	defer _self.ffiObject.decrementPointer()
	res, err := uniffiRustCallAsync[*Error](
		FfiConverterErrorINSTANCE,
		// completeFn
		func(handle C.uint64_t, status *C.RustCallStatus) C.uint64_t {
			res := C.ffi_slatedb_uniffi_rust_future_complete_u64(handle, status)
			return res
		},
		// liftFn
		func(ffi C.uint64_t) *DbIterator {
			return FfiConverterDbIteratorINSTANCE.Lift(ffi)
		},
		C.uniffi_slatedb_uniffi_fn_method_dbreader_scan_prefix(
			_pointer, FfiConverterBytesINSTANCE.Lower(prefix), FfiConverterKeyRangeINSTANCE.Lower(subrange)),
		// pollFn
		func(handle C.uint64_t, continuation C.UniffiRustFutureContinuationCallback, data C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_poll_u64(handle, continuation, data)
		},
		// freeFn
		func(handle C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_free_u64(handle)
		},
	)

	if err == nil {
		return res, nil
	}

	return res, err
}

// Scans rows whose keys start with `prefix`, restricted to `subrange`,
// using custom scan options.
func (_self *DbReader) ScanPrefixWithOptions(prefix []byte, subrange KeyRange, options ScanOptions) (*DbIterator, error) {
	_pointer := _self.ffiObject.incrementPointer("*DbReader")
	defer _self.ffiObject.decrementPointer()
	res, err := uniffiRustCallAsync[*Error](
		FfiConverterErrorINSTANCE,
		// completeFn
		func(handle C.uint64_t, status *C.RustCallStatus) C.uint64_t {
			res := C.ffi_slatedb_uniffi_rust_future_complete_u64(handle, status)
			return res
		},
		// liftFn
		func(ffi C.uint64_t) *DbIterator {
			return FfiConverterDbIteratorINSTANCE.Lift(ffi)
		},
		C.uniffi_slatedb_uniffi_fn_method_dbreader_scan_prefix_with_options(
			_pointer, FfiConverterBytesINSTANCE.Lower(prefix), FfiConverterKeyRangeINSTANCE.Lower(subrange), FfiConverterScanOptionsINSTANCE.Lower(options)),
		// pollFn
		func(handle C.uint64_t, continuation C.UniffiRustFutureContinuationCallback, data C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_poll_u64(handle, continuation, data)
		},
		// freeFn
		func(handle C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_free_u64(handle)
		},
	)

	if err == nil {
		return res, nil
	}

	return res, err
}

// Scans rows inside `range` using custom scan options.
func (_self *DbReader) ScanWithOptions(varRange KeyRange, options ScanOptions) (*DbIterator, error) {
	_pointer := _self.ffiObject.incrementPointer("*DbReader")
	defer _self.ffiObject.decrementPointer()
	res, err := uniffiRustCallAsync[*Error](
		FfiConverterErrorINSTANCE,
		// completeFn
		func(handle C.uint64_t, status *C.RustCallStatus) C.uint64_t {
			res := C.ffi_slatedb_uniffi_rust_future_complete_u64(handle, status)
			return res
		},
		// liftFn
		func(ffi C.uint64_t) *DbIterator {
			return FfiConverterDbIteratorINSTANCE.Lift(ffi)
		},
		C.uniffi_slatedb_uniffi_fn_method_dbreader_scan_with_options(
			_pointer, FfiConverterKeyRangeINSTANCE.Lower(varRange), FfiConverterScanOptionsINSTANCE.Lower(options)),
		// pollFn
		func(handle C.uint64_t, continuation C.UniffiRustFutureContinuationCallback, data C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_poll_u64(handle, continuation, data)
		},
		// freeFn
		func(handle C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_free_u64(handle)
		},
	)

	if err == nil {
		return res, nil
	}

	return res, err
}

// Closes the reader.
func (_self *DbReader) Shutdown() error {
	_pointer := _self.ffiObject.incrementPointer("*DbReader")
	defer _self.ffiObject.decrementPointer()
	_, err := uniffiRustCallAsync[*Error](
		FfiConverterErrorINSTANCE,
		// completeFn
		func(handle C.uint64_t, status *C.RustCallStatus) struct{} {
			C.ffi_slatedb_uniffi_rust_future_complete_void(handle, status)
			return struct{}{}
		},
		// liftFn
		func(_ struct{}) struct{} { return struct{}{} },
		C.uniffi_slatedb_uniffi_fn_method_dbreader_shutdown(
			_pointer),
		// pollFn
		func(handle C.uint64_t, continuation C.UniffiRustFutureContinuationCallback, data C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_poll_void(handle, continuation, data)
		},
		// freeFn
		func(handle C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_free_void(handle)
		},
	)

	if err == nil {
		return nil
	}

	return err
}

// Returns the latest reader status snapshot.
func (_self *DbReader) Status() DbStatus {
	_pointer := _self.ffiObject.incrementPointer("*DbReader")
	defer _self.ffiObject.decrementPointer()
	return FfiConverterDbStatusINSTANCE.Lift(rustCall(func(_uniffiStatus *C.RustCallStatus) RustBufferI {
		return GoRustBuffer{
			inner: C.uniffi_slatedb_uniffi_fn_method_dbreader_status(
				_pointer, _uniffiStatus),
		}
	}))
}

// Subscribes to durability and lifecycle changes.
func (_self *DbReader) Subscribe() *DbStatusSubscription {
	_pointer := _self.ffiObject.incrementPointer("*DbReader")
	defer _self.ffiObject.decrementPointer()
	return FfiConverterDbStatusSubscriptionINSTANCE.Lift(rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint64_t {
		return C.uniffi_slatedb_uniffi_fn_method_dbreader_subscribe(
			_pointer, _uniffiStatus)
	}))
}

// Warms selected cache content for one SST.
//
// Returns `Err` on the first failing target. If no block cache is
// configured, or if the SST is not reachable from the current manifest,
// the call is a no-op that returns `Ok(())`.
func (_self *DbReader) WarmSst(sstId SsTableId, targets []CacheTarget) error {
	_pointer := _self.ffiObject.incrementPointer("*DbReader")
	defer _self.ffiObject.decrementPointer()
	_, err := uniffiRustCallAsync[*Error](
		FfiConverterErrorINSTANCE,
		// completeFn
		func(handle C.uint64_t, status *C.RustCallStatus) struct{} {
			C.ffi_slatedb_uniffi_rust_future_complete_void(handle, status)
			return struct{}{}
		},
		// liftFn
		func(_ struct{}) struct{} { return struct{}{} },
		C.uniffi_slatedb_uniffi_fn_method_dbreader_warm_sst(
			_pointer, FfiConverterSsTableIdINSTANCE.Lower(sstId), FfiConverterSequenceCacheTargetINSTANCE.Lower(targets)),
		// pollFn
		func(handle C.uint64_t, continuation C.UniffiRustFutureContinuationCallback, data C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_poll_void(handle, continuation, data)
		},
		// freeFn
		func(handle C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_free_void(handle)
		},
	)

	if err == nil {
		return nil
	}

	return err
}
func (object *DbReader) Destroy() {
	runtime.SetFinalizer(object, nil)
	object.ffiObject.destroy()
}

type FfiConverterDbReader struct{}

var FfiConverterDbReaderINSTANCE = FfiConverterDbReader{}

func (c FfiConverterDbReader) Lift(handle C.uint64_t) *DbReader {
	result := &DbReader{
		newFfiObject(
			handle,
			func(handle C.uint64_t, status *C.RustCallStatus) C.uint64_t {
				return C.uniffi_slatedb_uniffi_fn_clone_dbreader(handle, status)
			},
			func(handle C.uint64_t, status *C.RustCallStatus) {
				C.uniffi_slatedb_uniffi_fn_free_dbreader(handle, status)
			},
		),
	}
	runtime.SetFinalizer(result, (*DbReader).Destroy)
	return result
}

func (c FfiConverterDbReader) Read(reader io.Reader) *DbReader {
	return c.Lift(C.uint64_t(readUint64(reader)))
}

func (c FfiConverterDbReader) Lower(value *DbReader) C.uint64_t {
	// TODO: this is bad - all synchronization from ObjectRuntime.go is discarded here,
	// because the handle will be decremented immediately after this function returns,
	// and someone will be left holding onto a non-locked handle.
	handle := value.ffiObject.incrementPointer("*DbReader")
	defer value.ffiObject.decrementPointer()
	return handle
}

func (c FfiConverterDbReader) Write(writer io.Writer, value *DbReader) {
	writeUint64(writer, uint64(c.Lower(value)))
}

func LiftFromExternalDbReader(handle uint64) *DbReader {
	return FfiConverterDbReaderINSTANCE.Lift(C.uint64_t(handle))
}

func LowerToExternalDbReader(value *DbReader) uint64 {
	return uint64(FfiConverterDbReaderINSTANCE.Lower(value))
}

type FfiDestroyerDbReader struct{}

func (_ FfiDestroyerDbReader) Destroy(value *DbReader) {
	value.Destroy()
}

// Builder for opening a read-only [`crate::DbReader`].
//
// Builders are single-use: calling [`DbReaderBuilder::build`] consumes the builder.
type DbReaderBuilderInterface interface {
	// Opens the reader and consumes this builder.
	Build() (*DbReader, error)
	// Decodes every SST block this reader fetches with the transform the
	// database's writer encodes with.
	WithBlockTransformer(transformer BlockTransformer) error
	// Sets DB cache. `db_cache_id` isolates this reader's entries from any other
	// `Db`/`DbReader` sharing the same cache; the caller is responsible for its
	// uniqueness and stability across reopens.
	WithDbCache(dbCache *DbCache, dbCacheId uint64) error
	// Disables the SST block and metadata cache.
	WithDbCacheDisabled() error
	// Sets the filter policies used when decoding SST filter blocks.
	//
	// Must match (or be a superset of) the writer's policies so SST filter
	// sub-blocks can be decoded; unrecognized policy names are silently
	// skipped. Defaults to a single bloom filter with 10 bits per key.
	WithFilterPolicies(policies []*FilterPolicy) error
	// Installs an application-defined merge operator used while reading merge rows.
	WithMergeOperator(mergeOperator MergeOperator) error
	// Installs an application-defined metrics recorder.
	WithMetricsRecorder(metricsRecorder MetricsRecorder) error
	// Applies custom reader options.
	WithOptions(options ReaderOptions) error
	// Sets how the reader chooses and refreshes database state.
	WithReaderMode(mode ReaderMode) error
	// Sets the segment extractor (RFC-0024). A reader opening a segmented
	// database must configure an extractor matching the one the database
	// was created with.
	WithSegmentExtractor(extractor PrefixExtractor) error
	// Reads wall time from `clock` instead of the process clock. Every timer
	// follows it: checkpoint lifetimes, manifest polls, TTL visibility and
	// the object-store retry backoff. On a frozen mock those wait until the
	// test advances the clock.
	WithSystemClock(clock *SystemClock) error
	// Uses a separate object store for WAL files.
	WithWalObjectStore(walObjectStore *ObjectStore) error
}

// Builder for opening a read-only [`crate::DbReader`].
//
// Builders are single-use: calling [`DbReaderBuilder::build`] consumes the builder.
type DbReaderBuilder struct {
	ffiObject FfiObject
}

// Creates a new reader builder for `path` in `object_store`.
func NewDbReaderBuilder(path string, objectStore *ObjectStore) *DbReaderBuilder {
	return FfiConverterDbReaderBuilderINSTANCE.Lift(rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint64_t {
		return C.uniffi_slatedb_uniffi_fn_constructor_dbreaderbuilder_new(FfiConverterStringINSTANCE.Lower(path), FfiConverterObjectStoreINSTANCE.Lower(objectStore), _uniffiStatus)
	}))
}

// Opens the reader and consumes this builder.
func (_self *DbReaderBuilder) Build() (*DbReader, error) {
	_pointer := _self.ffiObject.incrementPointer("*DbReaderBuilder")
	defer _self.ffiObject.decrementPointer()
	res, err := uniffiRustCallAsync[*Error](
		FfiConverterErrorINSTANCE,
		// completeFn
		func(handle C.uint64_t, status *C.RustCallStatus) C.uint64_t {
			res := C.ffi_slatedb_uniffi_rust_future_complete_u64(handle, status)
			return res
		},
		// liftFn
		func(ffi C.uint64_t) *DbReader {
			return FfiConverterDbReaderINSTANCE.Lift(ffi)
		},
		C.uniffi_slatedb_uniffi_fn_method_dbreaderbuilder_build(
			_pointer),
		// pollFn
		func(handle C.uint64_t, continuation C.UniffiRustFutureContinuationCallback, data C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_poll_u64(handle, continuation, data)
		},
		// freeFn
		func(handle C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_free_u64(handle)
		},
	)

	if err == nil {
		return res, nil
	}

	return res, err
}

// Decodes every SST block this reader fetches with the transform the
// database's writer encodes with.
func (_self *DbReaderBuilder) WithBlockTransformer(transformer BlockTransformer) error {
	_pointer := _self.ffiObject.incrementPointer("*DbReaderBuilder")
	defer _self.ffiObject.decrementPointer()
	_, _uniffiErr := rustCallWithError[*Error](FfiConverterError{}, func(_uniffiStatus *C.RustCallStatus) bool {
		C.uniffi_slatedb_uniffi_fn_method_dbreaderbuilder_with_block_transformer(
			_pointer, FfiConverterBlockTransformerINSTANCE.Lower(transformer), _uniffiStatus)
		return false
	})
	return _uniffiErr.AsError()
}

// Sets DB cache. `db_cache_id` isolates this reader's entries from any other
// `Db`/`DbReader` sharing the same cache; the caller is responsible for its
// uniqueness and stability across reopens.
func (_self *DbReaderBuilder) WithDbCache(dbCache *DbCache, dbCacheId uint64) error {
	_pointer := _self.ffiObject.incrementPointer("*DbReaderBuilder")
	defer _self.ffiObject.decrementPointer()
	_, _uniffiErr := rustCallWithError[*Error](FfiConverterError{}, func(_uniffiStatus *C.RustCallStatus) bool {
		C.uniffi_slatedb_uniffi_fn_method_dbreaderbuilder_with_db_cache(
			_pointer, FfiConverterDbCacheINSTANCE.Lower(dbCache), FfiConverterUint64INSTANCE.Lower(dbCacheId), _uniffiStatus)
		return false
	})
	return _uniffiErr.AsError()
}

// Disables the SST block and metadata cache.
func (_self *DbReaderBuilder) WithDbCacheDisabled() error {
	_pointer := _self.ffiObject.incrementPointer("*DbReaderBuilder")
	defer _self.ffiObject.decrementPointer()
	_, _uniffiErr := rustCallWithError[*Error](FfiConverterError{}, func(_uniffiStatus *C.RustCallStatus) bool {
		C.uniffi_slatedb_uniffi_fn_method_dbreaderbuilder_with_db_cache_disabled(
			_pointer, _uniffiStatus)
		return false
	})
	return _uniffiErr.AsError()
}

// Sets the filter policies used when decoding SST filter blocks.
//
// Must match (or be a superset of) the writer's policies so SST filter
// sub-blocks can be decoded; unrecognized policy names are silently
// skipped. Defaults to a single bloom filter with 10 bits per key.
func (_self *DbReaderBuilder) WithFilterPolicies(policies []*FilterPolicy) error {
	_pointer := _self.ffiObject.incrementPointer("*DbReaderBuilder")
	defer _self.ffiObject.decrementPointer()
	_, _uniffiErr := rustCallWithError[*Error](FfiConverterError{}, func(_uniffiStatus *C.RustCallStatus) bool {
		C.uniffi_slatedb_uniffi_fn_method_dbreaderbuilder_with_filter_policies(
			_pointer, FfiConverterSequenceFilterPolicyINSTANCE.Lower(policies), _uniffiStatus)
		return false
	})
	return _uniffiErr.AsError()
}

// Installs an application-defined merge operator used while reading merge rows.
func (_self *DbReaderBuilder) WithMergeOperator(mergeOperator MergeOperator) error {
	_pointer := _self.ffiObject.incrementPointer("*DbReaderBuilder")
	defer _self.ffiObject.decrementPointer()
	_, _uniffiErr := rustCallWithError[*Error](FfiConverterError{}, func(_uniffiStatus *C.RustCallStatus) bool {
		C.uniffi_slatedb_uniffi_fn_method_dbreaderbuilder_with_merge_operator(
			_pointer, FfiConverterMergeOperatorINSTANCE.Lower(mergeOperator), _uniffiStatus)
		return false
	})
	return _uniffiErr.AsError()
}

// Installs an application-defined metrics recorder.
func (_self *DbReaderBuilder) WithMetricsRecorder(metricsRecorder MetricsRecorder) error {
	_pointer := _self.ffiObject.incrementPointer("*DbReaderBuilder")
	defer _self.ffiObject.decrementPointer()
	_, _uniffiErr := rustCallWithError[*Error](FfiConverterError{}, func(_uniffiStatus *C.RustCallStatus) bool {
		C.uniffi_slatedb_uniffi_fn_method_dbreaderbuilder_with_metrics_recorder(
			_pointer, FfiConverterMetricsRecorderINSTANCE.Lower(metricsRecorder), _uniffiStatus)
		return false
	})
	return _uniffiErr.AsError()
}

// Applies custom reader options.
func (_self *DbReaderBuilder) WithOptions(options ReaderOptions) error {
	_pointer := _self.ffiObject.incrementPointer("*DbReaderBuilder")
	defer _self.ffiObject.decrementPointer()
	_, _uniffiErr := rustCallWithError[*Error](FfiConverterError{}, func(_uniffiStatus *C.RustCallStatus) bool {
		C.uniffi_slatedb_uniffi_fn_method_dbreaderbuilder_with_options(
			_pointer, FfiConverterReaderOptionsINSTANCE.Lower(options), _uniffiStatus)
		return false
	})
	return _uniffiErr.AsError()
}

// Sets how the reader chooses and refreshes database state.
func (_self *DbReaderBuilder) WithReaderMode(mode ReaderMode) error {
	_pointer := _self.ffiObject.incrementPointer("*DbReaderBuilder")
	defer _self.ffiObject.decrementPointer()
	_, _uniffiErr := rustCallWithError[*Error](FfiConverterError{}, func(_uniffiStatus *C.RustCallStatus) bool {
		C.uniffi_slatedb_uniffi_fn_method_dbreaderbuilder_with_reader_mode(
			_pointer, FfiConverterReaderModeINSTANCE.Lower(mode), _uniffiStatus)
		return false
	})
	return _uniffiErr.AsError()
}

// Sets the segment extractor (RFC-0024). A reader opening a segmented
// database must configure an extractor matching the one the database
// was created with.
func (_self *DbReaderBuilder) WithSegmentExtractor(extractor PrefixExtractor) error {
	_pointer := _self.ffiObject.incrementPointer("*DbReaderBuilder")
	defer _self.ffiObject.decrementPointer()
	_, _uniffiErr := rustCallWithError[*Error](FfiConverterError{}, func(_uniffiStatus *C.RustCallStatus) bool {
		C.uniffi_slatedb_uniffi_fn_method_dbreaderbuilder_with_segment_extractor(
			_pointer, FfiConverterPrefixExtractorINSTANCE.Lower(extractor), _uniffiStatus)
		return false
	})
	return _uniffiErr.AsError()
}

// Reads wall time from `clock` instead of the process clock. Every timer
// follows it: checkpoint lifetimes, manifest polls, TTL visibility and
// the object-store retry backoff. On a frozen mock those wait until the
// test advances the clock.
func (_self *DbReaderBuilder) WithSystemClock(clock *SystemClock) error {
	_pointer := _self.ffiObject.incrementPointer("*DbReaderBuilder")
	defer _self.ffiObject.decrementPointer()
	_, _uniffiErr := rustCallWithError[*Error](FfiConverterError{}, func(_uniffiStatus *C.RustCallStatus) bool {
		C.uniffi_slatedb_uniffi_fn_method_dbreaderbuilder_with_system_clock(
			_pointer, FfiConverterSystemClockINSTANCE.Lower(clock), _uniffiStatus)
		return false
	})
	return _uniffiErr.AsError()
}

// Uses a separate object store for WAL files.
func (_self *DbReaderBuilder) WithWalObjectStore(walObjectStore *ObjectStore) error {
	_pointer := _self.ffiObject.incrementPointer("*DbReaderBuilder")
	defer _self.ffiObject.decrementPointer()
	_, _uniffiErr := rustCallWithError[*Error](FfiConverterError{}, func(_uniffiStatus *C.RustCallStatus) bool {
		C.uniffi_slatedb_uniffi_fn_method_dbreaderbuilder_with_wal_object_store(
			_pointer, FfiConverterObjectStoreINSTANCE.Lower(walObjectStore), _uniffiStatus)
		return false
	})
	return _uniffiErr.AsError()
}
func (object *DbReaderBuilder) Destroy() {
	runtime.SetFinalizer(object, nil)
	object.ffiObject.destroy()
}

type FfiConverterDbReaderBuilder struct{}

var FfiConverterDbReaderBuilderINSTANCE = FfiConverterDbReaderBuilder{}

func (c FfiConverterDbReaderBuilder) Lift(handle C.uint64_t) *DbReaderBuilder {
	result := &DbReaderBuilder{
		newFfiObject(
			handle,
			func(handle C.uint64_t, status *C.RustCallStatus) C.uint64_t {
				return C.uniffi_slatedb_uniffi_fn_clone_dbreaderbuilder(handle, status)
			},
			func(handle C.uint64_t, status *C.RustCallStatus) {
				C.uniffi_slatedb_uniffi_fn_free_dbreaderbuilder(handle, status)
			},
		),
	}
	runtime.SetFinalizer(result, (*DbReaderBuilder).Destroy)
	return result
}

func (c FfiConverterDbReaderBuilder) Read(reader io.Reader) *DbReaderBuilder {
	return c.Lift(C.uint64_t(readUint64(reader)))
}

func (c FfiConverterDbReaderBuilder) Lower(value *DbReaderBuilder) C.uint64_t {
	// TODO: this is bad - all synchronization from ObjectRuntime.go is discarded here,
	// because the handle will be decremented immediately after this function returns,
	// and someone will be left holding onto a non-locked handle.
	handle := value.ffiObject.incrementPointer("*DbReaderBuilder")
	defer value.ffiObject.decrementPointer()
	return handle
}

func (c FfiConverterDbReaderBuilder) Write(writer io.Writer, value *DbReaderBuilder) {
	writeUint64(writer, uint64(c.Lower(value)))
}

func LiftFromExternalDbReaderBuilder(handle uint64) *DbReaderBuilder {
	return FfiConverterDbReaderBuilderINSTANCE.Lift(C.uint64_t(handle))
}

func LowerToExternalDbReaderBuilder(value *DbReaderBuilder) uint64 {
	return uint64(FfiConverterDbReaderBuilderINSTANCE.Lower(value))
}

type FfiDestroyerDbReaderBuilder struct{}

func (_ FfiDestroyerDbReaderBuilder) Destroy(value *DbReaderBuilder) {
	value.Destroy()
}

// Read-only snapshot representing a consistent view of the database.
type DbSnapshotInterface interface {
	// Reads the value visible in this snapshot for `key`.
	Get(key []byte) (*[]byte, error)
	// Reads the row version visible in this snapshot for `key`.
	GetKeyValue(key []byte) (*KeyValue, error)
	// Reads the row version visible in this snapshot for `key` using custom read options.
	GetKeyValueWithOptions(key []byte, options ReadOptions) (*KeyValue, error)
	// Reads the value visible in this snapshot for `key` using custom read options.
	GetWithOptions(key []byte, options ReadOptions) (*[]byte, error)
	// Scans rows inside `range` as of this snapshot.
	Scan(varRange KeyRange) (*DbIterator, error)
	// Scans rows whose keys start with `prefix` as of this snapshot,
	// restricted to `subrange`.
	ScanPrefix(prefix []byte, subrange KeyRange) (*DbIterator, error)
	// Scans rows whose keys start with `prefix` as of this snapshot,
	// restricted to `subrange`, using custom options.
	ScanPrefixWithOptions(prefix []byte, subrange KeyRange, options ScanOptions) (*DbIterator, error)
	// Scans rows inside `range` as of this snapshot using custom scan options.
	ScanWithOptions(varRange KeyRange, options ScanOptions) (*DbIterator, error)
}

// Read-only snapshot representing a consistent view of the database.
type DbSnapshot struct {
	ffiObject FfiObject
}

// Reads the value visible in this snapshot for `key`.
func (_self *DbSnapshot) Get(key []byte) (*[]byte, error) {
	_pointer := _self.ffiObject.incrementPointer("*DbSnapshot")
	defer _self.ffiObject.decrementPointer()
	res, err := uniffiRustCallAsync[*Error](
		FfiConverterErrorINSTANCE,
		// completeFn
		func(handle C.uint64_t, status *C.RustCallStatus) RustBufferI {
			res := C.ffi_slatedb_uniffi_rust_future_complete_rust_buffer(handle, status)
			return GoRustBuffer{
				inner: res,
			}
		},
		// liftFn
		func(ffi RustBufferI) *[]byte {
			return FfiConverterOptionalBytesINSTANCE.Lift(ffi)
		},
		C.uniffi_slatedb_uniffi_fn_method_dbsnapshot_get(
			_pointer, FfiConverterBytesINSTANCE.Lower(key)),
		// pollFn
		func(handle C.uint64_t, continuation C.UniffiRustFutureContinuationCallback, data C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_poll_rust_buffer(handle, continuation, data)
		},
		// freeFn
		func(handle C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_free_rust_buffer(handle)
		},
	)

	if err == nil {
		return res, nil
	}

	return res, err
}

// Reads the row version visible in this snapshot for `key`.
func (_self *DbSnapshot) GetKeyValue(key []byte) (*KeyValue, error) {
	_pointer := _self.ffiObject.incrementPointer("*DbSnapshot")
	defer _self.ffiObject.decrementPointer()
	res, err := uniffiRustCallAsync[*Error](
		FfiConverterErrorINSTANCE,
		// completeFn
		func(handle C.uint64_t, status *C.RustCallStatus) RustBufferI {
			res := C.ffi_slatedb_uniffi_rust_future_complete_rust_buffer(handle, status)
			return GoRustBuffer{
				inner: res,
			}
		},
		// liftFn
		func(ffi RustBufferI) *KeyValue {
			return FfiConverterOptionalKeyValueINSTANCE.Lift(ffi)
		},
		C.uniffi_slatedb_uniffi_fn_method_dbsnapshot_get_key_value(
			_pointer, FfiConverterBytesINSTANCE.Lower(key)),
		// pollFn
		func(handle C.uint64_t, continuation C.UniffiRustFutureContinuationCallback, data C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_poll_rust_buffer(handle, continuation, data)
		},
		// freeFn
		func(handle C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_free_rust_buffer(handle)
		},
	)

	if err == nil {
		return res, nil
	}

	return res, err
}

// Reads the row version visible in this snapshot for `key` using custom read options.
func (_self *DbSnapshot) GetKeyValueWithOptions(key []byte, options ReadOptions) (*KeyValue, error) {
	_pointer := _self.ffiObject.incrementPointer("*DbSnapshot")
	defer _self.ffiObject.decrementPointer()
	res, err := uniffiRustCallAsync[*Error](
		FfiConverterErrorINSTANCE,
		// completeFn
		func(handle C.uint64_t, status *C.RustCallStatus) RustBufferI {
			res := C.ffi_slatedb_uniffi_rust_future_complete_rust_buffer(handle, status)
			return GoRustBuffer{
				inner: res,
			}
		},
		// liftFn
		func(ffi RustBufferI) *KeyValue {
			return FfiConverterOptionalKeyValueINSTANCE.Lift(ffi)
		},
		C.uniffi_slatedb_uniffi_fn_method_dbsnapshot_get_key_value_with_options(
			_pointer, FfiConverterBytesINSTANCE.Lower(key), FfiConverterReadOptionsINSTANCE.Lower(options)),
		// pollFn
		func(handle C.uint64_t, continuation C.UniffiRustFutureContinuationCallback, data C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_poll_rust_buffer(handle, continuation, data)
		},
		// freeFn
		func(handle C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_free_rust_buffer(handle)
		},
	)

	if err == nil {
		return res, nil
	}

	return res, err
}

// Reads the value visible in this snapshot for `key` using custom read options.
func (_self *DbSnapshot) GetWithOptions(key []byte, options ReadOptions) (*[]byte, error) {
	_pointer := _self.ffiObject.incrementPointer("*DbSnapshot")
	defer _self.ffiObject.decrementPointer()
	res, err := uniffiRustCallAsync[*Error](
		FfiConverterErrorINSTANCE,
		// completeFn
		func(handle C.uint64_t, status *C.RustCallStatus) RustBufferI {
			res := C.ffi_slatedb_uniffi_rust_future_complete_rust_buffer(handle, status)
			return GoRustBuffer{
				inner: res,
			}
		},
		// liftFn
		func(ffi RustBufferI) *[]byte {
			return FfiConverterOptionalBytesINSTANCE.Lift(ffi)
		},
		C.uniffi_slatedb_uniffi_fn_method_dbsnapshot_get_with_options(
			_pointer, FfiConverterBytesINSTANCE.Lower(key), FfiConverterReadOptionsINSTANCE.Lower(options)),
		// pollFn
		func(handle C.uint64_t, continuation C.UniffiRustFutureContinuationCallback, data C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_poll_rust_buffer(handle, continuation, data)
		},
		// freeFn
		func(handle C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_free_rust_buffer(handle)
		},
	)

	if err == nil {
		return res, nil
	}

	return res, err
}

// Scans rows inside `range` as of this snapshot.
func (_self *DbSnapshot) Scan(varRange KeyRange) (*DbIterator, error) {
	_pointer := _self.ffiObject.incrementPointer("*DbSnapshot")
	defer _self.ffiObject.decrementPointer()
	res, err := uniffiRustCallAsync[*Error](
		FfiConverterErrorINSTANCE,
		// completeFn
		func(handle C.uint64_t, status *C.RustCallStatus) C.uint64_t {
			res := C.ffi_slatedb_uniffi_rust_future_complete_u64(handle, status)
			return res
		},
		// liftFn
		func(ffi C.uint64_t) *DbIterator {
			return FfiConverterDbIteratorINSTANCE.Lift(ffi)
		},
		C.uniffi_slatedb_uniffi_fn_method_dbsnapshot_scan(
			_pointer, FfiConverterKeyRangeINSTANCE.Lower(varRange)),
		// pollFn
		func(handle C.uint64_t, continuation C.UniffiRustFutureContinuationCallback, data C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_poll_u64(handle, continuation, data)
		},
		// freeFn
		func(handle C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_free_u64(handle)
		},
	)

	if err == nil {
		return res, nil
	}

	return res, err
}

// Scans rows whose keys start with `prefix` as of this snapshot,
// restricted to `subrange`.
func (_self *DbSnapshot) ScanPrefix(prefix []byte, subrange KeyRange) (*DbIterator, error) {
	_pointer := _self.ffiObject.incrementPointer("*DbSnapshot")
	defer _self.ffiObject.decrementPointer()
	res, err := uniffiRustCallAsync[*Error](
		FfiConverterErrorINSTANCE,
		// completeFn
		func(handle C.uint64_t, status *C.RustCallStatus) C.uint64_t {
			res := C.ffi_slatedb_uniffi_rust_future_complete_u64(handle, status)
			return res
		},
		// liftFn
		func(ffi C.uint64_t) *DbIterator {
			return FfiConverterDbIteratorINSTANCE.Lift(ffi)
		},
		C.uniffi_slatedb_uniffi_fn_method_dbsnapshot_scan_prefix(
			_pointer, FfiConverterBytesINSTANCE.Lower(prefix), FfiConverterKeyRangeINSTANCE.Lower(subrange)),
		// pollFn
		func(handle C.uint64_t, continuation C.UniffiRustFutureContinuationCallback, data C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_poll_u64(handle, continuation, data)
		},
		// freeFn
		func(handle C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_free_u64(handle)
		},
	)

	if err == nil {
		return res, nil
	}

	return res, err
}

// Scans rows whose keys start with `prefix` as of this snapshot,
// restricted to `subrange`, using custom options.
func (_self *DbSnapshot) ScanPrefixWithOptions(prefix []byte, subrange KeyRange, options ScanOptions) (*DbIterator, error) {
	_pointer := _self.ffiObject.incrementPointer("*DbSnapshot")
	defer _self.ffiObject.decrementPointer()
	res, err := uniffiRustCallAsync[*Error](
		FfiConverterErrorINSTANCE,
		// completeFn
		func(handle C.uint64_t, status *C.RustCallStatus) C.uint64_t {
			res := C.ffi_slatedb_uniffi_rust_future_complete_u64(handle, status)
			return res
		},
		// liftFn
		func(ffi C.uint64_t) *DbIterator {
			return FfiConverterDbIteratorINSTANCE.Lift(ffi)
		},
		C.uniffi_slatedb_uniffi_fn_method_dbsnapshot_scan_prefix_with_options(
			_pointer, FfiConverterBytesINSTANCE.Lower(prefix), FfiConverterKeyRangeINSTANCE.Lower(subrange), FfiConverterScanOptionsINSTANCE.Lower(options)),
		// pollFn
		func(handle C.uint64_t, continuation C.UniffiRustFutureContinuationCallback, data C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_poll_u64(handle, continuation, data)
		},
		// freeFn
		func(handle C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_free_u64(handle)
		},
	)

	if err == nil {
		return res, nil
	}

	return res, err
}

// Scans rows inside `range` as of this snapshot using custom scan options.
func (_self *DbSnapshot) ScanWithOptions(varRange KeyRange, options ScanOptions) (*DbIterator, error) {
	_pointer := _self.ffiObject.incrementPointer("*DbSnapshot")
	defer _self.ffiObject.decrementPointer()
	res, err := uniffiRustCallAsync[*Error](
		FfiConverterErrorINSTANCE,
		// completeFn
		func(handle C.uint64_t, status *C.RustCallStatus) C.uint64_t {
			res := C.ffi_slatedb_uniffi_rust_future_complete_u64(handle, status)
			return res
		},
		// liftFn
		func(ffi C.uint64_t) *DbIterator {
			return FfiConverterDbIteratorINSTANCE.Lift(ffi)
		},
		C.uniffi_slatedb_uniffi_fn_method_dbsnapshot_scan_with_options(
			_pointer, FfiConverterKeyRangeINSTANCE.Lower(varRange), FfiConverterScanOptionsINSTANCE.Lower(options)),
		// pollFn
		func(handle C.uint64_t, continuation C.UniffiRustFutureContinuationCallback, data C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_poll_u64(handle, continuation, data)
		},
		// freeFn
		func(handle C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_free_u64(handle)
		},
	)

	if err == nil {
		return res, nil
	}

	return res, err
}
func (object *DbSnapshot) Destroy() {
	runtime.SetFinalizer(object, nil)
	object.ffiObject.destroy()
}

type FfiConverterDbSnapshot struct{}

var FfiConverterDbSnapshotINSTANCE = FfiConverterDbSnapshot{}

func (c FfiConverterDbSnapshot) Lift(handle C.uint64_t) *DbSnapshot {
	result := &DbSnapshot{
		newFfiObject(
			handle,
			func(handle C.uint64_t, status *C.RustCallStatus) C.uint64_t {
				return C.uniffi_slatedb_uniffi_fn_clone_dbsnapshot(handle, status)
			},
			func(handle C.uint64_t, status *C.RustCallStatus) {
				C.uniffi_slatedb_uniffi_fn_free_dbsnapshot(handle, status)
			},
		),
	}
	runtime.SetFinalizer(result, (*DbSnapshot).Destroy)
	return result
}

func (c FfiConverterDbSnapshot) Read(reader io.Reader) *DbSnapshot {
	return c.Lift(C.uint64_t(readUint64(reader)))
}

func (c FfiConverterDbSnapshot) Lower(value *DbSnapshot) C.uint64_t {
	// TODO: this is bad - all synchronization from ObjectRuntime.go is discarded here,
	// because the handle will be decremented immediately after this function returns,
	// and someone will be left holding onto a non-locked handle.
	handle := value.ffiObject.incrementPointer("*DbSnapshot")
	defer value.ffiObject.decrementPointer()
	return handle
}

func (c FfiConverterDbSnapshot) Write(writer io.Writer, value *DbSnapshot) {
	writeUint64(writer, uint64(c.Lower(value)))
}

func LiftFromExternalDbSnapshot(handle uint64) *DbSnapshot {
	return FfiConverterDbSnapshotINSTANCE.Lift(C.uint64_t(handle))
}

func LowerToExternalDbSnapshot(value *DbSnapshot) uint64 {
	return uint64(FfiConverterDbSnapshotINSTANCE.Lower(value))
}

type FfiDestroyerDbSnapshot struct{}

func (_ FfiDestroyerDbSnapshot) Destroy(value *DbSnapshot) {
	value.Destroy()
}

// A subscription to database status changes.
type DbStatusSubscriptionInterface interface {
	// Returns the current status.
	Status() DbStatus
	// Waits for durability to advance or for the database to close.
	// Returns None when the timeout expires.
	WaitForChange(durableSeq uint64, timeoutMs uint32) (*DbStatus, error)
}

// A subscription to database status changes.
type DbStatusSubscription struct {
	ffiObject FfiObject
}

// Returns the current status.
func (_self *DbStatusSubscription) Status() DbStatus {
	_pointer := _self.ffiObject.incrementPointer("*DbStatusSubscription")
	defer _self.ffiObject.decrementPointer()
	return FfiConverterDbStatusINSTANCE.Lift(rustCall(func(_uniffiStatus *C.RustCallStatus) RustBufferI {
		return GoRustBuffer{
			inner: C.uniffi_slatedb_uniffi_fn_method_dbstatussubscription_status(
				_pointer, _uniffiStatus),
		}
	}))
}

// Waits for durability to advance or for the database to close.
// Returns None when the timeout expires.
func (_self *DbStatusSubscription) WaitForChange(durableSeq uint64, timeoutMs uint32) (*DbStatus, error) {
	_pointer := _self.ffiObject.incrementPointer("*DbStatusSubscription")
	defer _self.ffiObject.decrementPointer()
	res, err := uniffiRustCallAsync[*Error](
		FfiConverterErrorINSTANCE,
		// completeFn
		func(handle C.uint64_t, status *C.RustCallStatus) RustBufferI {
			res := C.ffi_slatedb_uniffi_rust_future_complete_rust_buffer(handle, status)
			return GoRustBuffer{
				inner: res,
			}
		},
		// liftFn
		func(ffi RustBufferI) *DbStatus {
			return FfiConverterOptionalDbStatusINSTANCE.Lift(ffi)
		},
		C.uniffi_slatedb_uniffi_fn_method_dbstatussubscription_wait_for_change(
			_pointer, FfiConverterUint64INSTANCE.Lower(durableSeq), FfiConverterUint32INSTANCE.Lower(timeoutMs)),
		// pollFn
		func(handle C.uint64_t, continuation C.UniffiRustFutureContinuationCallback, data C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_poll_rust_buffer(handle, continuation, data)
		},
		// freeFn
		func(handle C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_free_rust_buffer(handle)
		},
	)

	if err == nil {
		return res, nil
	}

	return res, err
}
func (object *DbStatusSubscription) Destroy() {
	runtime.SetFinalizer(object, nil)
	object.ffiObject.destroy()
}

type FfiConverterDbStatusSubscription struct{}

var FfiConverterDbStatusSubscriptionINSTANCE = FfiConverterDbStatusSubscription{}

func (c FfiConverterDbStatusSubscription) Lift(handle C.uint64_t) *DbStatusSubscription {
	result := &DbStatusSubscription{
		newFfiObject(
			handle,
			func(handle C.uint64_t, status *C.RustCallStatus) C.uint64_t {
				return C.uniffi_slatedb_uniffi_fn_clone_dbstatussubscription(handle, status)
			},
			func(handle C.uint64_t, status *C.RustCallStatus) {
				C.uniffi_slatedb_uniffi_fn_free_dbstatussubscription(handle, status)
			},
		),
	}
	runtime.SetFinalizer(result, (*DbStatusSubscription).Destroy)
	return result
}

func (c FfiConverterDbStatusSubscription) Read(reader io.Reader) *DbStatusSubscription {
	return c.Lift(C.uint64_t(readUint64(reader)))
}

func (c FfiConverterDbStatusSubscription) Lower(value *DbStatusSubscription) C.uint64_t {
	// TODO: this is bad - all synchronization from ObjectRuntime.go is discarded here,
	// because the handle will be decremented immediately after this function returns,
	// and someone will be left holding onto a non-locked handle.
	handle := value.ffiObject.incrementPointer("*DbStatusSubscription")
	defer value.ffiObject.decrementPointer()
	return handle
}

func (c FfiConverterDbStatusSubscription) Write(writer io.Writer, value *DbStatusSubscription) {
	writeUint64(writer, uint64(c.Lower(value)))
}

func LiftFromExternalDbStatusSubscription(handle uint64) *DbStatusSubscription {
	return FfiConverterDbStatusSubscriptionINSTANCE.Lift(C.uint64_t(handle))
}

func LowerToExternalDbStatusSubscription(value *DbStatusSubscription) uint64 {
	return uint64(FfiConverterDbStatusSubscriptionINSTANCE.Lower(value))
}

type FfiDestroyerDbStatusSubscription struct{}

func (_ FfiDestroyerDbStatusSubscription) Destroy(value *DbStatusSubscription) {
	value.Destroy()
}

// Transaction handle returned by [`crate::Db::begin`].
//
// A transaction becomes unusable after `commit`, `commit_with_options`, or
// `rollback`.
type DbTransactionInterface interface {
	// Commits the transaction.
	//
	// Returns `None` when the transaction performed no writes.
	Commit() (**WriteHandle, error)
	// Commits the transaction using custom write options.
	//
	// Returns `None` when the transaction performed no writes.
	CommitWithOptions(options WriteOptions) (**WriteHandle, error)
	// Buffers a delete inside the transaction.
	Delete(key []byte) error
	// Reads the value visible to this transaction for `key`.
	Get(key []byte) (*[]byte, error)
	// Reads the row version visible to this transaction for `key`.
	GetKeyValue(key []byte) (*KeyValue, error)
	// Reads the row version visible to this transaction for `key` using custom options.
	GetKeyValueWithOptions(key []byte, options ReadOptions) (*KeyValue, error)
	// Reads the value visible to this transaction for `key` using custom read options.
	GetWithOptions(key []byte, options ReadOptions) (*[]byte, error)
	// Returns the transaction identifier as a UUID string.
	Id() string
	// Marks keys as read for conflict detection.
	MarkRead(keys [][]byte) error
	// Buffers a merge operand inside the transaction.
	Merge(key []byte, operand []byte) error
	// Buffers a merge operand inside the transaction using custom merge options.
	MergeWithOptions(key []byte, operand []byte, options MergeOptions) error
	// Buffers a put inside the transaction.
	Put(key []byte, value []byte) error
	// Buffers a put inside the transaction using custom put options.
	PutWithOptions(key []byte, value []byte, options PutOptions) error
	// Rolls back the transaction and marks it completed.
	Rollback() error
	// Scans rows inside `range` as visible to this transaction.
	Scan(varRange KeyRange) (*DbIterator, error)
	// Scans rows whose keys start with `prefix` as visible to this transaction,
	// restricted to `subrange`.
	ScanPrefix(prefix []byte, subrange KeyRange) (*DbIterator, error)
	// Scans rows whose keys start with `prefix` as visible to this transaction,
	// restricted to `subrange`, using custom options.
	ScanPrefixWithOptions(prefix []byte, subrange KeyRange, options ScanOptions) (*DbIterator, error)
	// Scans rows inside `range` as visible to this transaction using custom options.
	ScanWithOptions(varRange KeyRange, options ScanOptions) (*DbIterator, error)
	// Returns the sequence number assigned when the transaction started.
	Seqnum() uint64
	// Excludes written keys from transaction conflict detection.
	UnmarkWrite(keys [][]byte) error
}

// Transaction handle returned by [`crate::Db::begin`].
//
// A transaction becomes unusable after `commit`, `commit_with_options`, or
// `rollback`.
type DbTransaction struct {
	ffiObject FfiObject
}

// Commits the transaction.
//
// Returns `None` when the transaction performed no writes.
func (_self *DbTransaction) Commit() (**WriteHandle, error) {
	_pointer := _self.ffiObject.incrementPointer("*DbTransaction")
	defer _self.ffiObject.decrementPointer()
	res, err := uniffiRustCallAsync[*Error](
		FfiConverterErrorINSTANCE,
		// completeFn
		func(handle C.uint64_t, status *C.RustCallStatus) RustBufferI {
			res := C.ffi_slatedb_uniffi_rust_future_complete_rust_buffer(handle, status)
			return GoRustBuffer{
				inner: res,
			}
		},
		// liftFn
		func(ffi RustBufferI) **WriteHandle {
			return FfiConverterOptionalWriteHandleINSTANCE.Lift(ffi)
		},
		C.uniffi_slatedb_uniffi_fn_method_dbtransaction_commit(
			_pointer),
		// pollFn
		func(handle C.uint64_t, continuation C.UniffiRustFutureContinuationCallback, data C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_poll_rust_buffer(handle, continuation, data)
		},
		// freeFn
		func(handle C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_free_rust_buffer(handle)
		},
	)

	if err == nil {
		return res, nil
	}

	return res, err
}

// Commits the transaction using custom write options.
//
// Returns `None` when the transaction performed no writes.
func (_self *DbTransaction) CommitWithOptions(options WriteOptions) (**WriteHandle, error) {
	_pointer := _self.ffiObject.incrementPointer("*DbTransaction")
	defer _self.ffiObject.decrementPointer()
	res, err := uniffiRustCallAsync[*Error](
		FfiConverterErrorINSTANCE,
		// completeFn
		func(handle C.uint64_t, status *C.RustCallStatus) RustBufferI {
			res := C.ffi_slatedb_uniffi_rust_future_complete_rust_buffer(handle, status)
			return GoRustBuffer{
				inner: res,
			}
		},
		// liftFn
		func(ffi RustBufferI) **WriteHandle {
			return FfiConverterOptionalWriteHandleINSTANCE.Lift(ffi)
		},
		C.uniffi_slatedb_uniffi_fn_method_dbtransaction_commit_with_options(
			_pointer, FfiConverterWriteOptionsINSTANCE.Lower(options)),
		// pollFn
		func(handle C.uint64_t, continuation C.UniffiRustFutureContinuationCallback, data C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_poll_rust_buffer(handle, continuation, data)
		},
		// freeFn
		func(handle C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_free_rust_buffer(handle)
		},
	)

	if err == nil {
		return res, nil
	}

	return res, err
}

// Buffers a delete inside the transaction.
func (_self *DbTransaction) Delete(key []byte) error {
	_pointer := _self.ffiObject.incrementPointer("*DbTransaction")
	defer _self.ffiObject.decrementPointer()
	_, err := uniffiRustCallAsync[*Error](
		FfiConverterErrorINSTANCE,
		// completeFn
		func(handle C.uint64_t, status *C.RustCallStatus) struct{} {
			C.ffi_slatedb_uniffi_rust_future_complete_void(handle, status)
			return struct{}{}
		},
		// liftFn
		func(_ struct{}) struct{} { return struct{}{} },
		C.uniffi_slatedb_uniffi_fn_method_dbtransaction_delete(
			_pointer, FfiConverterBytesINSTANCE.Lower(key)),
		// pollFn
		func(handle C.uint64_t, continuation C.UniffiRustFutureContinuationCallback, data C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_poll_void(handle, continuation, data)
		},
		// freeFn
		func(handle C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_free_void(handle)
		},
	)

	if err == nil {
		return nil
	}

	return err
}

// Reads the value visible to this transaction for `key`.
func (_self *DbTransaction) Get(key []byte) (*[]byte, error) {
	_pointer := _self.ffiObject.incrementPointer("*DbTransaction")
	defer _self.ffiObject.decrementPointer()
	res, err := uniffiRustCallAsync[*Error](
		FfiConverterErrorINSTANCE,
		// completeFn
		func(handle C.uint64_t, status *C.RustCallStatus) RustBufferI {
			res := C.ffi_slatedb_uniffi_rust_future_complete_rust_buffer(handle, status)
			return GoRustBuffer{
				inner: res,
			}
		},
		// liftFn
		func(ffi RustBufferI) *[]byte {
			return FfiConverterOptionalBytesINSTANCE.Lift(ffi)
		},
		C.uniffi_slatedb_uniffi_fn_method_dbtransaction_get(
			_pointer, FfiConverterBytesINSTANCE.Lower(key)),
		// pollFn
		func(handle C.uint64_t, continuation C.UniffiRustFutureContinuationCallback, data C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_poll_rust_buffer(handle, continuation, data)
		},
		// freeFn
		func(handle C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_free_rust_buffer(handle)
		},
	)

	if err == nil {
		return res, nil
	}

	return res, err
}

// Reads the row version visible to this transaction for `key`.
func (_self *DbTransaction) GetKeyValue(key []byte) (*KeyValue, error) {
	_pointer := _self.ffiObject.incrementPointer("*DbTransaction")
	defer _self.ffiObject.decrementPointer()
	res, err := uniffiRustCallAsync[*Error](
		FfiConverterErrorINSTANCE,
		// completeFn
		func(handle C.uint64_t, status *C.RustCallStatus) RustBufferI {
			res := C.ffi_slatedb_uniffi_rust_future_complete_rust_buffer(handle, status)
			return GoRustBuffer{
				inner: res,
			}
		},
		// liftFn
		func(ffi RustBufferI) *KeyValue {
			return FfiConverterOptionalKeyValueINSTANCE.Lift(ffi)
		},
		C.uniffi_slatedb_uniffi_fn_method_dbtransaction_get_key_value(
			_pointer, FfiConverterBytesINSTANCE.Lower(key)),
		// pollFn
		func(handle C.uint64_t, continuation C.UniffiRustFutureContinuationCallback, data C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_poll_rust_buffer(handle, continuation, data)
		},
		// freeFn
		func(handle C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_free_rust_buffer(handle)
		},
	)

	if err == nil {
		return res, nil
	}

	return res, err
}

// Reads the row version visible to this transaction for `key` using custom options.
func (_self *DbTransaction) GetKeyValueWithOptions(key []byte, options ReadOptions) (*KeyValue, error) {
	_pointer := _self.ffiObject.incrementPointer("*DbTransaction")
	defer _self.ffiObject.decrementPointer()
	res, err := uniffiRustCallAsync[*Error](
		FfiConverterErrorINSTANCE,
		// completeFn
		func(handle C.uint64_t, status *C.RustCallStatus) RustBufferI {
			res := C.ffi_slatedb_uniffi_rust_future_complete_rust_buffer(handle, status)
			return GoRustBuffer{
				inner: res,
			}
		},
		// liftFn
		func(ffi RustBufferI) *KeyValue {
			return FfiConverterOptionalKeyValueINSTANCE.Lift(ffi)
		},
		C.uniffi_slatedb_uniffi_fn_method_dbtransaction_get_key_value_with_options(
			_pointer, FfiConverterBytesINSTANCE.Lower(key), FfiConverterReadOptionsINSTANCE.Lower(options)),
		// pollFn
		func(handle C.uint64_t, continuation C.UniffiRustFutureContinuationCallback, data C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_poll_rust_buffer(handle, continuation, data)
		},
		// freeFn
		func(handle C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_free_rust_buffer(handle)
		},
	)

	if err == nil {
		return res, nil
	}

	return res, err
}

// Reads the value visible to this transaction for `key` using custom read options.
func (_self *DbTransaction) GetWithOptions(key []byte, options ReadOptions) (*[]byte, error) {
	_pointer := _self.ffiObject.incrementPointer("*DbTransaction")
	defer _self.ffiObject.decrementPointer()
	res, err := uniffiRustCallAsync[*Error](
		FfiConverterErrorINSTANCE,
		// completeFn
		func(handle C.uint64_t, status *C.RustCallStatus) RustBufferI {
			res := C.ffi_slatedb_uniffi_rust_future_complete_rust_buffer(handle, status)
			return GoRustBuffer{
				inner: res,
			}
		},
		// liftFn
		func(ffi RustBufferI) *[]byte {
			return FfiConverterOptionalBytesINSTANCE.Lift(ffi)
		},
		C.uniffi_slatedb_uniffi_fn_method_dbtransaction_get_with_options(
			_pointer, FfiConverterBytesINSTANCE.Lower(key), FfiConverterReadOptionsINSTANCE.Lower(options)),
		// pollFn
		func(handle C.uint64_t, continuation C.UniffiRustFutureContinuationCallback, data C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_poll_rust_buffer(handle, continuation, data)
		},
		// freeFn
		func(handle C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_free_rust_buffer(handle)
		},
	)

	if err == nil {
		return res, nil
	}

	return res, err
}

// Returns the transaction identifier as a UUID string.
func (_self *DbTransaction) Id() string {
	_pointer := _self.ffiObject.incrementPointer("*DbTransaction")
	defer _self.ffiObject.decrementPointer()
	return FfiConverterStringINSTANCE.Lift(rustCall(func(_uniffiStatus *C.RustCallStatus) RustBufferI {
		return GoRustBuffer{
			inner: C.uniffi_slatedb_uniffi_fn_method_dbtransaction_id(
				_pointer, _uniffiStatus),
		}
	}))
}

// Marks keys as read for conflict detection.
func (_self *DbTransaction) MarkRead(keys [][]byte) error {
	_pointer := _self.ffiObject.incrementPointer("*DbTransaction")
	defer _self.ffiObject.decrementPointer()
	_, err := uniffiRustCallAsync[*Error](
		FfiConverterErrorINSTANCE,
		// completeFn
		func(handle C.uint64_t, status *C.RustCallStatus) struct{} {
			C.ffi_slatedb_uniffi_rust_future_complete_void(handle, status)
			return struct{}{}
		},
		// liftFn
		func(_ struct{}) struct{} { return struct{}{} },
		C.uniffi_slatedb_uniffi_fn_method_dbtransaction_mark_read(
			_pointer, FfiConverterSequenceBytesINSTANCE.Lower(keys)),
		// pollFn
		func(handle C.uint64_t, continuation C.UniffiRustFutureContinuationCallback, data C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_poll_void(handle, continuation, data)
		},
		// freeFn
		func(handle C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_free_void(handle)
		},
	)

	if err == nil {
		return nil
	}

	return err
}

// Buffers a merge operand inside the transaction.
func (_self *DbTransaction) Merge(key []byte, operand []byte) error {
	_pointer := _self.ffiObject.incrementPointer("*DbTransaction")
	defer _self.ffiObject.decrementPointer()
	_, err := uniffiRustCallAsync[*Error](
		FfiConverterErrorINSTANCE,
		// completeFn
		func(handle C.uint64_t, status *C.RustCallStatus) struct{} {
			C.ffi_slatedb_uniffi_rust_future_complete_void(handle, status)
			return struct{}{}
		},
		// liftFn
		func(_ struct{}) struct{} { return struct{}{} },
		C.uniffi_slatedb_uniffi_fn_method_dbtransaction_merge(
			_pointer, FfiConverterBytesINSTANCE.Lower(key), FfiConverterBytesINSTANCE.Lower(operand)),
		// pollFn
		func(handle C.uint64_t, continuation C.UniffiRustFutureContinuationCallback, data C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_poll_void(handle, continuation, data)
		},
		// freeFn
		func(handle C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_free_void(handle)
		},
	)

	if err == nil {
		return nil
	}

	return err
}

// Buffers a merge operand inside the transaction using custom merge options.
func (_self *DbTransaction) MergeWithOptions(key []byte, operand []byte, options MergeOptions) error {
	_pointer := _self.ffiObject.incrementPointer("*DbTransaction")
	defer _self.ffiObject.decrementPointer()
	_, err := uniffiRustCallAsync[*Error](
		FfiConverterErrorINSTANCE,
		// completeFn
		func(handle C.uint64_t, status *C.RustCallStatus) struct{} {
			C.ffi_slatedb_uniffi_rust_future_complete_void(handle, status)
			return struct{}{}
		},
		// liftFn
		func(_ struct{}) struct{} { return struct{}{} },
		C.uniffi_slatedb_uniffi_fn_method_dbtransaction_merge_with_options(
			_pointer, FfiConverterBytesINSTANCE.Lower(key), FfiConverterBytesINSTANCE.Lower(operand), FfiConverterMergeOptionsINSTANCE.Lower(options)),
		// pollFn
		func(handle C.uint64_t, continuation C.UniffiRustFutureContinuationCallback, data C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_poll_void(handle, continuation, data)
		},
		// freeFn
		func(handle C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_free_void(handle)
		},
	)

	if err == nil {
		return nil
	}

	return err
}

// Buffers a put inside the transaction.
func (_self *DbTransaction) Put(key []byte, value []byte) error {
	_pointer := _self.ffiObject.incrementPointer("*DbTransaction")
	defer _self.ffiObject.decrementPointer()
	_, err := uniffiRustCallAsync[*Error](
		FfiConverterErrorINSTANCE,
		// completeFn
		func(handle C.uint64_t, status *C.RustCallStatus) struct{} {
			C.ffi_slatedb_uniffi_rust_future_complete_void(handle, status)
			return struct{}{}
		},
		// liftFn
		func(_ struct{}) struct{} { return struct{}{} },
		C.uniffi_slatedb_uniffi_fn_method_dbtransaction_put(
			_pointer, FfiConverterBytesINSTANCE.Lower(key), FfiConverterBytesINSTANCE.Lower(value)),
		// pollFn
		func(handle C.uint64_t, continuation C.UniffiRustFutureContinuationCallback, data C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_poll_void(handle, continuation, data)
		},
		// freeFn
		func(handle C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_free_void(handle)
		},
	)

	if err == nil {
		return nil
	}

	return err
}

// Buffers a put inside the transaction using custom put options.
func (_self *DbTransaction) PutWithOptions(key []byte, value []byte, options PutOptions) error {
	_pointer := _self.ffiObject.incrementPointer("*DbTransaction")
	defer _self.ffiObject.decrementPointer()
	_, err := uniffiRustCallAsync[*Error](
		FfiConverterErrorINSTANCE,
		// completeFn
		func(handle C.uint64_t, status *C.RustCallStatus) struct{} {
			C.ffi_slatedb_uniffi_rust_future_complete_void(handle, status)
			return struct{}{}
		},
		// liftFn
		func(_ struct{}) struct{} { return struct{}{} },
		C.uniffi_slatedb_uniffi_fn_method_dbtransaction_put_with_options(
			_pointer, FfiConverterBytesINSTANCE.Lower(key), FfiConverterBytesINSTANCE.Lower(value), FfiConverterPutOptionsINSTANCE.Lower(options)),
		// pollFn
		func(handle C.uint64_t, continuation C.UniffiRustFutureContinuationCallback, data C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_poll_void(handle, continuation, data)
		},
		// freeFn
		func(handle C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_free_void(handle)
		},
	)

	if err == nil {
		return nil
	}

	return err
}

// Rolls back the transaction and marks it completed.
func (_self *DbTransaction) Rollback() error {
	_pointer := _self.ffiObject.incrementPointer("*DbTransaction")
	defer _self.ffiObject.decrementPointer()
	_, err := uniffiRustCallAsync[*Error](
		FfiConverterErrorINSTANCE,
		// completeFn
		func(handle C.uint64_t, status *C.RustCallStatus) struct{} {
			C.ffi_slatedb_uniffi_rust_future_complete_void(handle, status)
			return struct{}{}
		},
		// liftFn
		func(_ struct{}) struct{} { return struct{}{} },
		C.uniffi_slatedb_uniffi_fn_method_dbtransaction_rollback(
			_pointer),
		// pollFn
		func(handle C.uint64_t, continuation C.UniffiRustFutureContinuationCallback, data C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_poll_void(handle, continuation, data)
		},
		// freeFn
		func(handle C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_free_void(handle)
		},
	)

	if err == nil {
		return nil
	}

	return err
}

// Scans rows inside `range` as visible to this transaction.
func (_self *DbTransaction) Scan(varRange KeyRange) (*DbIterator, error) {
	_pointer := _self.ffiObject.incrementPointer("*DbTransaction")
	defer _self.ffiObject.decrementPointer()
	res, err := uniffiRustCallAsync[*Error](
		FfiConverterErrorINSTANCE,
		// completeFn
		func(handle C.uint64_t, status *C.RustCallStatus) C.uint64_t {
			res := C.ffi_slatedb_uniffi_rust_future_complete_u64(handle, status)
			return res
		},
		// liftFn
		func(ffi C.uint64_t) *DbIterator {
			return FfiConverterDbIteratorINSTANCE.Lift(ffi)
		},
		C.uniffi_slatedb_uniffi_fn_method_dbtransaction_scan(
			_pointer, FfiConverterKeyRangeINSTANCE.Lower(varRange)),
		// pollFn
		func(handle C.uint64_t, continuation C.UniffiRustFutureContinuationCallback, data C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_poll_u64(handle, continuation, data)
		},
		// freeFn
		func(handle C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_free_u64(handle)
		},
	)

	if err == nil {
		return res, nil
	}

	return res, err
}

// Scans rows whose keys start with `prefix` as visible to this transaction,
// restricted to `subrange`.
func (_self *DbTransaction) ScanPrefix(prefix []byte, subrange KeyRange) (*DbIterator, error) {
	_pointer := _self.ffiObject.incrementPointer("*DbTransaction")
	defer _self.ffiObject.decrementPointer()
	res, err := uniffiRustCallAsync[*Error](
		FfiConverterErrorINSTANCE,
		// completeFn
		func(handle C.uint64_t, status *C.RustCallStatus) C.uint64_t {
			res := C.ffi_slatedb_uniffi_rust_future_complete_u64(handle, status)
			return res
		},
		// liftFn
		func(ffi C.uint64_t) *DbIterator {
			return FfiConverterDbIteratorINSTANCE.Lift(ffi)
		},
		C.uniffi_slatedb_uniffi_fn_method_dbtransaction_scan_prefix(
			_pointer, FfiConverterBytesINSTANCE.Lower(prefix), FfiConverterKeyRangeINSTANCE.Lower(subrange)),
		// pollFn
		func(handle C.uint64_t, continuation C.UniffiRustFutureContinuationCallback, data C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_poll_u64(handle, continuation, data)
		},
		// freeFn
		func(handle C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_free_u64(handle)
		},
	)

	if err == nil {
		return res, nil
	}

	return res, err
}

// Scans rows whose keys start with `prefix` as visible to this transaction,
// restricted to `subrange`, using custom options.
func (_self *DbTransaction) ScanPrefixWithOptions(prefix []byte, subrange KeyRange, options ScanOptions) (*DbIterator, error) {
	_pointer := _self.ffiObject.incrementPointer("*DbTransaction")
	defer _self.ffiObject.decrementPointer()
	res, err := uniffiRustCallAsync[*Error](
		FfiConverterErrorINSTANCE,
		// completeFn
		func(handle C.uint64_t, status *C.RustCallStatus) C.uint64_t {
			res := C.ffi_slatedb_uniffi_rust_future_complete_u64(handle, status)
			return res
		},
		// liftFn
		func(ffi C.uint64_t) *DbIterator {
			return FfiConverterDbIteratorINSTANCE.Lift(ffi)
		},
		C.uniffi_slatedb_uniffi_fn_method_dbtransaction_scan_prefix_with_options(
			_pointer, FfiConverterBytesINSTANCE.Lower(prefix), FfiConverterKeyRangeINSTANCE.Lower(subrange), FfiConverterScanOptionsINSTANCE.Lower(options)),
		// pollFn
		func(handle C.uint64_t, continuation C.UniffiRustFutureContinuationCallback, data C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_poll_u64(handle, continuation, data)
		},
		// freeFn
		func(handle C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_free_u64(handle)
		},
	)

	if err == nil {
		return res, nil
	}

	return res, err
}

// Scans rows inside `range` as visible to this transaction using custom options.
func (_self *DbTransaction) ScanWithOptions(varRange KeyRange, options ScanOptions) (*DbIterator, error) {
	_pointer := _self.ffiObject.incrementPointer("*DbTransaction")
	defer _self.ffiObject.decrementPointer()
	res, err := uniffiRustCallAsync[*Error](
		FfiConverterErrorINSTANCE,
		// completeFn
		func(handle C.uint64_t, status *C.RustCallStatus) C.uint64_t {
			res := C.ffi_slatedb_uniffi_rust_future_complete_u64(handle, status)
			return res
		},
		// liftFn
		func(ffi C.uint64_t) *DbIterator {
			return FfiConverterDbIteratorINSTANCE.Lift(ffi)
		},
		C.uniffi_slatedb_uniffi_fn_method_dbtransaction_scan_with_options(
			_pointer, FfiConverterKeyRangeINSTANCE.Lower(varRange), FfiConverterScanOptionsINSTANCE.Lower(options)),
		// pollFn
		func(handle C.uint64_t, continuation C.UniffiRustFutureContinuationCallback, data C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_poll_u64(handle, continuation, data)
		},
		// freeFn
		func(handle C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_free_u64(handle)
		},
	)

	if err == nil {
		return res, nil
	}

	return res, err
}

// Returns the sequence number assigned when the transaction started.
func (_self *DbTransaction) Seqnum() uint64 {
	_pointer := _self.ffiObject.incrementPointer("*DbTransaction")
	defer _self.ffiObject.decrementPointer()
	return FfiConverterUint64INSTANCE.Lift(rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint64_t {
		return C.uniffi_slatedb_uniffi_fn_method_dbtransaction_seqnum(
			_pointer, _uniffiStatus)
	}))
}

// Excludes written keys from transaction conflict detection.
func (_self *DbTransaction) UnmarkWrite(keys [][]byte) error {
	_pointer := _self.ffiObject.incrementPointer("*DbTransaction")
	defer _self.ffiObject.decrementPointer()
	_, err := uniffiRustCallAsync[*Error](
		FfiConverterErrorINSTANCE,
		// completeFn
		func(handle C.uint64_t, status *C.RustCallStatus) struct{} {
			C.ffi_slatedb_uniffi_rust_future_complete_void(handle, status)
			return struct{}{}
		},
		// liftFn
		func(_ struct{}) struct{} { return struct{}{} },
		C.uniffi_slatedb_uniffi_fn_method_dbtransaction_unmark_write(
			_pointer, FfiConverterSequenceBytesINSTANCE.Lower(keys)),
		// pollFn
		func(handle C.uint64_t, continuation C.UniffiRustFutureContinuationCallback, data C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_poll_void(handle, continuation, data)
		},
		// freeFn
		func(handle C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_free_void(handle)
		},
	)

	if err == nil {
		return nil
	}

	return err
}
func (object *DbTransaction) Destroy() {
	runtime.SetFinalizer(object, nil)
	object.ffiObject.destroy()
}

type FfiConverterDbTransaction struct{}

var FfiConverterDbTransactionINSTANCE = FfiConverterDbTransaction{}

func (c FfiConverterDbTransaction) Lift(handle C.uint64_t) *DbTransaction {
	result := &DbTransaction{
		newFfiObject(
			handle,
			func(handle C.uint64_t, status *C.RustCallStatus) C.uint64_t {
				return C.uniffi_slatedb_uniffi_fn_clone_dbtransaction(handle, status)
			},
			func(handle C.uint64_t, status *C.RustCallStatus) {
				C.uniffi_slatedb_uniffi_fn_free_dbtransaction(handle, status)
			},
		),
	}
	runtime.SetFinalizer(result, (*DbTransaction).Destroy)
	return result
}

func (c FfiConverterDbTransaction) Read(reader io.Reader) *DbTransaction {
	return c.Lift(C.uint64_t(readUint64(reader)))
}

func (c FfiConverterDbTransaction) Lower(value *DbTransaction) C.uint64_t {
	// TODO: this is bad - all synchronization from ObjectRuntime.go is discarded here,
	// because the handle will be decremented immediately after this function returns,
	// and someone will be left holding onto a non-locked handle.
	handle := value.ffiObject.incrementPointer("*DbTransaction")
	defer value.ffiObject.decrementPointer()
	return handle
}

func (c FfiConverterDbTransaction) Write(writer io.Writer, value *DbTransaction) {
	writeUint64(writer, uint64(c.Lower(value)))
}

func LiftFromExternalDbTransaction(handle uint64) *DbTransaction {
	return FfiConverterDbTransactionINSTANCE.Lift(C.uint64_t(handle))
}

func LowerToExternalDbTransaction(value *DbTransaction) uint64 {
	return uint64(FfiConverterDbTransactionINSTANCE.Lower(value))
}

type FfiDestroyerDbTransaction struct{}

func (_ FfiDestroyerDbTransaction) Destroy(value *DbTransaction) {
	value.Destroy()
}

// Built-in atomic-backed metrics recorder with snapshot access.
type DefaultMetricsRecorderInterface interface {
	// Returns the metric matching `name` and the exact label set, if present.
	MetricByNameAndLabels(name string, labels []MetricLabel) *Metric
	// Returns every metric with the requested name.
	MetricsByName(name string) []Metric
	RegisterCounter(name string, description *string, labels []MetricLabel) Counter
	RegisterGauge(name string, description *string, labels []MetricLabel) Gauge
	RegisterHistogram(name string, description *string, labels []MetricLabel, boundaries []float64) Histogram
	RegisterUpDownCounter(name string, description *string, labels []MetricLabel) UpDownCounter
	// Returns a point-in-time snapshot of every registered metric.
	Snapshot() []Metric
}

// Built-in atomic-backed metrics recorder with snapshot access.
type DefaultMetricsRecorder struct {
	ffiObject FfiObject
}

// Creates an empty default metrics recorder.
func NewDefaultMetricsRecorder() *DefaultMetricsRecorder {
	return FfiConverterDefaultMetricsRecorderINSTANCE.Lift(rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint64_t {
		return C.uniffi_slatedb_uniffi_fn_constructor_defaultmetricsrecorder_new(_uniffiStatus)
	}))
}

// Returns the metric matching `name` and the exact label set, if present.
func (_self *DefaultMetricsRecorder) MetricByNameAndLabels(name string, labels []MetricLabel) *Metric {
	_pointer := _self.ffiObject.incrementPointer("*DefaultMetricsRecorder")
	defer _self.ffiObject.decrementPointer()
	return FfiConverterOptionalMetricINSTANCE.Lift(rustCall(func(_uniffiStatus *C.RustCallStatus) RustBufferI {
		return GoRustBuffer{
			inner: C.uniffi_slatedb_uniffi_fn_method_defaultmetricsrecorder_metric_by_name_and_labels(
				_pointer, FfiConverterStringINSTANCE.Lower(name), FfiConverterSequenceMetricLabelINSTANCE.Lower(labels), _uniffiStatus),
		}
	}))
}

// Returns every metric with the requested name.
func (_self *DefaultMetricsRecorder) MetricsByName(name string) []Metric {
	_pointer := _self.ffiObject.incrementPointer("*DefaultMetricsRecorder")
	defer _self.ffiObject.decrementPointer()
	return FfiConverterSequenceMetricINSTANCE.Lift(rustCall(func(_uniffiStatus *C.RustCallStatus) RustBufferI {
		return GoRustBuffer{
			inner: C.uniffi_slatedb_uniffi_fn_method_defaultmetricsrecorder_metrics_by_name(
				_pointer, FfiConverterStringINSTANCE.Lower(name), _uniffiStatus),
		}
	}))
}

func (_self *DefaultMetricsRecorder) RegisterCounter(name string, description *string, labels []MetricLabel) Counter {
	_pointer := _self.ffiObject.incrementPointer("*DefaultMetricsRecorder")
	defer _self.ffiObject.decrementPointer()
	return FfiConverterCounterINSTANCE.Lift(rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint64_t {
		return C.uniffi_slatedb_uniffi_fn_method_defaultmetricsrecorder_register_counter(
			_pointer, FfiConverterStringINSTANCE.Lower(name), FfiConverterOptionalStringINSTANCE.Lower(description), FfiConverterSequenceMetricLabelINSTANCE.Lower(labels), _uniffiStatus)
	}))
}

func (_self *DefaultMetricsRecorder) RegisterGauge(name string, description *string, labels []MetricLabel) Gauge {
	_pointer := _self.ffiObject.incrementPointer("*DefaultMetricsRecorder")
	defer _self.ffiObject.decrementPointer()
	return FfiConverterGaugeINSTANCE.Lift(rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint64_t {
		return C.uniffi_slatedb_uniffi_fn_method_defaultmetricsrecorder_register_gauge(
			_pointer, FfiConverterStringINSTANCE.Lower(name), FfiConverterOptionalStringINSTANCE.Lower(description), FfiConverterSequenceMetricLabelINSTANCE.Lower(labels), _uniffiStatus)
	}))
}

func (_self *DefaultMetricsRecorder) RegisterHistogram(name string, description *string, labels []MetricLabel, boundaries []float64) Histogram {
	_pointer := _self.ffiObject.incrementPointer("*DefaultMetricsRecorder")
	defer _self.ffiObject.decrementPointer()
	return FfiConverterHistogramINSTANCE.Lift(rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint64_t {
		return C.uniffi_slatedb_uniffi_fn_method_defaultmetricsrecorder_register_histogram(
			_pointer, FfiConverterStringINSTANCE.Lower(name), FfiConverterOptionalStringINSTANCE.Lower(description), FfiConverterSequenceMetricLabelINSTANCE.Lower(labels), FfiConverterSequenceFloat64INSTANCE.Lower(boundaries), _uniffiStatus)
	}))
}

func (_self *DefaultMetricsRecorder) RegisterUpDownCounter(name string, description *string, labels []MetricLabel) UpDownCounter {
	_pointer := _self.ffiObject.incrementPointer("*DefaultMetricsRecorder")
	defer _self.ffiObject.decrementPointer()
	return FfiConverterUpDownCounterINSTANCE.Lift(rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint64_t {
		return C.uniffi_slatedb_uniffi_fn_method_defaultmetricsrecorder_register_up_down_counter(
			_pointer, FfiConverterStringINSTANCE.Lower(name), FfiConverterOptionalStringINSTANCE.Lower(description), FfiConverterSequenceMetricLabelINSTANCE.Lower(labels), _uniffiStatus)
	}))
}

// Returns a point-in-time snapshot of every registered metric.
func (_self *DefaultMetricsRecorder) Snapshot() []Metric {
	_pointer := _self.ffiObject.incrementPointer("*DefaultMetricsRecorder")
	defer _self.ffiObject.decrementPointer()
	return FfiConverterSequenceMetricINSTANCE.Lift(rustCall(func(_uniffiStatus *C.RustCallStatus) RustBufferI {
		return GoRustBuffer{
			inner: C.uniffi_slatedb_uniffi_fn_method_defaultmetricsrecorder_snapshot(
				_pointer, _uniffiStatus),
		}
	}))
}
func (object *DefaultMetricsRecorder) Destroy() {
	runtime.SetFinalizer(object, nil)
	object.ffiObject.destroy()
}

type FfiConverterDefaultMetricsRecorder struct{}

var FfiConverterDefaultMetricsRecorderINSTANCE = FfiConverterDefaultMetricsRecorder{}

func (c FfiConverterDefaultMetricsRecorder) Lift(handle C.uint64_t) *DefaultMetricsRecorder {
	result := &DefaultMetricsRecorder{
		newFfiObject(
			handle,
			func(handle C.uint64_t, status *C.RustCallStatus) C.uint64_t {
				return C.uniffi_slatedb_uniffi_fn_clone_defaultmetricsrecorder(handle, status)
			},
			func(handle C.uint64_t, status *C.RustCallStatus) {
				C.uniffi_slatedb_uniffi_fn_free_defaultmetricsrecorder(handle, status)
			},
		),
	}
	runtime.SetFinalizer(result, (*DefaultMetricsRecorder).Destroy)
	return result
}

func (c FfiConverterDefaultMetricsRecorder) Read(reader io.Reader) *DefaultMetricsRecorder {
	return c.Lift(C.uint64_t(readUint64(reader)))
}

func (c FfiConverterDefaultMetricsRecorder) Lower(value *DefaultMetricsRecorder) C.uint64_t {
	// TODO: this is bad - all synchronization from ObjectRuntime.go is discarded here,
	// because the handle will be decremented immediately after this function returns,
	// and someone will be left holding onto a non-locked handle.
	handle := value.ffiObject.incrementPointer("*DefaultMetricsRecorder")
	defer value.ffiObject.decrementPointer()
	return handle
}

func (c FfiConverterDefaultMetricsRecorder) Write(writer io.Writer, value *DefaultMetricsRecorder) {
	writeUint64(writer, uint64(c.Lower(value)))
}

func LiftFromExternalDefaultMetricsRecorder(handle uint64) *DefaultMetricsRecorder {
	return FfiConverterDefaultMetricsRecorderINSTANCE.Lift(C.uint64_t(handle))
}

func LowerToExternalDefaultMetricsRecorder(value *DefaultMetricsRecorder) uint64 {
	return uint64(FfiConverterDefaultMetricsRecorderINSTANCE.Lower(value))
}

type FfiDestroyerDefaultMetricsRecorder struct{}

func (_ FfiDestroyerDefaultMetricsRecorder) Destroy(value *DefaultMetricsRecorder) {
	value.Destroy()
}

// A filter policy used to build and read SST filters.
//
// Construct one with [`FilterPolicy::bloom`] or
// [`FilterPolicy::bloom_with_options`] for the built-in bloom filter.
type FilterPolicyInterface interface {
	// Returns the policy name encoded into SSTs that use this policy.
	Name() string
}

// A filter policy used to build and read SST filters.
//
// Construct one with [`FilterPolicy::bloom`] or
// [`FilterPolicy::bloom_with_options`] for the built-in bloom filter.
type FilterPolicy struct {
	ffiObject FfiObject
}

// Constructs a bloom filter policy with the given bits per key,
// whole-key filtering enabled, and no prefix extractor.
func FilterPolicyBloom(bitsPerKey uint32) *FilterPolicy {
	return FfiConverterFilterPolicyINSTANCE.Lift(rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint64_t {
		return C.uniffi_slatedb_uniffi_fn_constructor_filterpolicy_bloom(FfiConverterUint32INSTANCE.Lower(bitsPerKey), _uniffiStatus)
	}))
}

// Constructs a bloom filter policy from the supplied options, with an
// optional prefix extractor enabling prefix-based bloom filtering.
func FilterPolicyBloomWithOptions(options BloomFilterOptions, prefixExtractor *PrefixExtractor) *FilterPolicy {
	return FfiConverterFilterPolicyINSTANCE.Lift(rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint64_t {
		return C.uniffi_slatedb_uniffi_fn_constructor_filterpolicy_bloom_with_options(FfiConverterBloomFilterOptionsINSTANCE.Lower(options), FfiConverterOptionalPrefixExtractorINSTANCE.Lower(prefixExtractor), _uniffiStatus)
	}))
}

// Returns the policy name encoded into SSTs that use this policy.
func (_self *FilterPolicy) Name() string {
	_pointer := _self.ffiObject.incrementPointer("*FilterPolicy")
	defer _self.ffiObject.decrementPointer()
	return FfiConverterStringINSTANCE.Lift(rustCall(func(_uniffiStatus *C.RustCallStatus) RustBufferI {
		return GoRustBuffer{
			inner: C.uniffi_slatedb_uniffi_fn_method_filterpolicy_name(
				_pointer, _uniffiStatus),
		}
	}))
}
func (object *FilterPolicy) Destroy() {
	runtime.SetFinalizer(object, nil)
	object.ffiObject.destroy()
}

type FfiConverterFilterPolicy struct{}

var FfiConverterFilterPolicyINSTANCE = FfiConverterFilterPolicy{}

func (c FfiConverterFilterPolicy) Lift(handle C.uint64_t) *FilterPolicy {
	result := &FilterPolicy{
		newFfiObject(
			handle,
			func(handle C.uint64_t, status *C.RustCallStatus) C.uint64_t {
				return C.uniffi_slatedb_uniffi_fn_clone_filterpolicy(handle, status)
			},
			func(handle C.uint64_t, status *C.RustCallStatus) {
				C.uniffi_slatedb_uniffi_fn_free_filterpolicy(handle, status)
			},
		),
	}
	runtime.SetFinalizer(result, (*FilterPolicy).Destroy)
	return result
}

func (c FfiConverterFilterPolicy) Read(reader io.Reader) *FilterPolicy {
	return c.Lift(C.uint64_t(readUint64(reader)))
}

func (c FfiConverterFilterPolicy) Lower(value *FilterPolicy) C.uint64_t {
	// TODO: this is bad - all synchronization from ObjectRuntime.go is discarded here,
	// because the handle will be decremented immediately after this function returns,
	// and someone will be left holding onto a non-locked handle.
	handle := value.ffiObject.incrementPointer("*FilterPolicy")
	defer value.ffiObject.decrementPointer()
	return handle
}

func (c FfiConverterFilterPolicy) Write(writer io.Writer, value *FilterPolicy) {
	writeUint64(writer, uint64(c.Lower(value)))
}

func LiftFromExternalFilterPolicy(handle uint64) *FilterPolicy {
	return FfiConverterFilterPolicyINSTANCE.Lift(C.uint64_t(handle))
}

func LowerToExternalFilterPolicy(value *FilterPolicy) uint64 {
	return uint64(FfiConverterFilterPolicyINSTANCE.Lower(value))
}

type FfiDestroyerFilterPolicy struct{}

func (_ FfiDestroyerFilterPolicy) Destroy(value *FilterPolicy) {
	value.Destroy()
}

// Handle for a gauge metric.
type Gauge interface {
	// Sets the gauge to `value`.
	Set(value int64)
}

// Handle for a gauge metric.
type GaugeImpl struct {
	ffiObject FfiObject
}

// Sets the gauge to `value`.
func (_self *GaugeImpl) Set(value int64) {
	_pointer := _self.ffiObject.incrementPointer("Gauge")
	defer _self.ffiObject.decrementPointer()
	rustCall(func(_uniffiStatus *C.RustCallStatus) bool {
		C.uniffi_slatedb_uniffi_fn_method_gauge_set(
			_pointer, FfiConverterInt64INSTANCE.Lower(value), _uniffiStatus)
		return false
	})
}
func (object *GaugeImpl) Destroy() {
	runtime.SetFinalizer(object, nil)
	object.ffiObject.destroy()
}

type FfiConverterGauge struct {
	handleMap *concurrentHandleMap[Gauge]
}

var FfiConverterGaugeINSTANCE = FfiConverterGauge{
	handleMap: newConcurrentHandleMap[Gauge](),
}

func (c FfiConverterGauge) Lift(handle C.uint64_t) Gauge {
	if uint64(handle)&1 == 0 {
		// Rust-generated handle (even), construct a new object wrapping the handle
		result := &GaugeImpl{
			newFfiObject(
				handle,
				func(handle C.uint64_t, status *C.RustCallStatus) C.uint64_t {
					return C.uniffi_slatedb_uniffi_fn_clone_gauge(handle, status)
				},
				func(handle C.uint64_t, status *C.RustCallStatus) {
					C.uniffi_slatedb_uniffi_fn_free_gauge(handle, status)
				},
			),
		}
		runtime.SetFinalizer(result, (*GaugeImpl).Destroy)
		return result
	} else {
		// Go-generated handle (odd), retrieve from the handle map
		val, ok := c.handleMap.tryGet(uint64(handle))
		if !ok {
			panic(fmt.Errorf("no callback in handle map: %d", handle))
		}
		c.handleMap.remove(uint64(handle))
		return val
	}
}

func (c FfiConverterGauge) Read(reader io.Reader) Gauge {
	return c.Lift(C.uint64_t(readUint64(reader)))
}

func (c FfiConverterGauge) Lower(value Gauge) C.uint64_t {
	// TODO: this is bad - all synchronization from ObjectRuntime.go is discarded here,
	// because the handle will be decremented immediately after this function returns,
	// and someone will be left holding onto a non-locked handle.
	if val, ok := value.(*GaugeImpl); ok {
		// Rust-backed object, clone the handle
		handle := val.ffiObject.incrementPointer("Gauge")
		defer val.ffiObject.decrementPointer()
		return handle
	} else {
		// Go-backed object, insert into handle map
		return C.uint64_t(c.handleMap.insert(value))
	}
}

func (c FfiConverterGauge) Write(writer io.Writer, value Gauge) {
	writeUint64(writer, uint64(c.Lower(value)))
}

func LiftFromExternalGauge(handle uint64) Gauge {
	return FfiConverterGaugeINSTANCE.Lift(C.uint64_t(handle))
}

func LowerToExternalGauge(value Gauge) uint64 {
	return uint64(FfiConverterGaugeINSTANCE.Lower(value))
}

type FfiDestroyerGauge struct{}

func (_ FfiDestroyerGauge) Destroy(value Gauge) {
	if val, ok := value.(*GaugeImpl); ok {
		val.Destroy()
	}
}

//export slatedb_uniffi_metrics_cgo_dispatchCallbackInterfaceGaugeMethod0
func slatedb_uniffi_metrics_cgo_dispatchCallbackInterfaceGaugeMethod0(uniffiHandle C.uint64_t, value C.int64_t, uniffiOutReturn *C.void, callStatus *C.RustCallStatus) {
	handle := uint64(uniffiHandle)
	uniffiObj, ok := FfiConverterGaugeINSTANCE.handleMap.tryGet(handle)
	if !ok {
		panic(fmt.Errorf("no callback in handle map: %d", handle))
	}

	uniffiObj.Set(
		FfiConverterInt64INSTANCE.Lift(value),
	)

}

var UniffiVTableCallbackInterfaceGaugeINSTANCE = C.UniffiVTableCallbackInterfaceGauge{
	uniffiFree:  (C.UniffiCallbackInterfaceFree)(C.slatedb_uniffi_metrics_cgo_dispatchCallbackInterfaceGaugeFree),
	uniffiClone: (C.UniffiCallbackInterfaceClone)(C.slatedb_uniffi_metrics_cgo_dispatchCallbackInterfaceGaugeClone),
	set:         (C.UniffiCallbackInterfaceGaugeMethod0)(C.slatedb_uniffi_metrics_cgo_dispatchCallbackInterfaceGaugeMethod0),
}

//export slatedb_uniffi_metrics_cgo_dispatchCallbackInterfaceGaugeFree
func slatedb_uniffi_metrics_cgo_dispatchCallbackInterfaceGaugeFree(handle C.uint64_t) {
	FfiConverterGaugeINSTANCE.handleMap.remove(uint64(handle))
}

//export slatedb_uniffi_metrics_cgo_dispatchCallbackInterfaceGaugeClone
func slatedb_uniffi_metrics_cgo_dispatchCallbackInterfaceGaugeClone(handle C.uint64_t) C.uint64_t {
	val, ok := FfiConverterGaugeINSTANCE.handleMap.tryGet(uint64(handle))
	if !ok {
		panic(fmt.Errorf("no callback in handle map: %d", handle))
	}
	return C.uint64_t(FfiConverterGaugeINSTANCE.handleMap.insert(val))
}

func (c FfiConverterGauge) register() {
	C.uniffi_slatedb_uniffi_fn_init_callback_vtable_gauge(&UniffiVTableCallbackInterfaceGaugeINSTANCE)
}

// Handle for a histogram metric.
type Histogram interface {
	// Records `value` in the histogram.
	Record(value float64)
}

// Handle for a histogram metric.
type HistogramImpl struct {
	ffiObject FfiObject
}

// Records `value` in the histogram.
func (_self *HistogramImpl) Record(value float64) {
	_pointer := _self.ffiObject.incrementPointer("Histogram")
	defer _self.ffiObject.decrementPointer()
	rustCall(func(_uniffiStatus *C.RustCallStatus) bool {
		C.uniffi_slatedb_uniffi_fn_method_histogram_record(
			_pointer, FfiConverterFloat64INSTANCE.Lower(value), _uniffiStatus)
		return false
	})
}
func (object *HistogramImpl) Destroy() {
	runtime.SetFinalizer(object, nil)
	object.ffiObject.destroy()
}

type FfiConverterHistogram struct {
	handleMap *concurrentHandleMap[Histogram]
}

var FfiConverterHistogramINSTANCE = FfiConverterHistogram{
	handleMap: newConcurrentHandleMap[Histogram](),
}

func (c FfiConverterHistogram) Lift(handle C.uint64_t) Histogram {
	if uint64(handle)&1 == 0 {
		// Rust-generated handle (even), construct a new object wrapping the handle
		result := &HistogramImpl{
			newFfiObject(
				handle,
				func(handle C.uint64_t, status *C.RustCallStatus) C.uint64_t {
					return C.uniffi_slatedb_uniffi_fn_clone_histogram(handle, status)
				},
				func(handle C.uint64_t, status *C.RustCallStatus) {
					C.uniffi_slatedb_uniffi_fn_free_histogram(handle, status)
				},
			),
		}
		runtime.SetFinalizer(result, (*HistogramImpl).Destroy)
		return result
	} else {
		// Go-generated handle (odd), retrieve from the handle map
		val, ok := c.handleMap.tryGet(uint64(handle))
		if !ok {
			panic(fmt.Errorf("no callback in handle map: %d", handle))
		}
		c.handleMap.remove(uint64(handle))
		return val
	}
}

func (c FfiConverterHistogram) Read(reader io.Reader) Histogram {
	return c.Lift(C.uint64_t(readUint64(reader)))
}

func (c FfiConverterHistogram) Lower(value Histogram) C.uint64_t {
	// TODO: this is bad - all synchronization from ObjectRuntime.go is discarded here,
	// because the handle will be decremented immediately after this function returns,
	// and someone will be left holding onto a non-locked handle.
	if val, ok := value.(*HistogramImpl); ok {
		// Rust-backed object, clone the handle
		handle := val.ffiObject.incrementPointer("Histogram")
		defer val.ffiObject.decrementPointer()
		return handle
	} else {
		// Go-backed object, insert into handle map
		return C.uint64_t(c.handleMap.insert(value))
	}
}

func (c FfiConverterHistogram) Write(writer io.Writer, value Histogram) {
	writeUint64(writer, uint64(c.Lower(value)))
}

func LiftFromExternalHistogram(handle uint64) Histogram {
	return FfiConverterHistogramINSTANCE.Lift(C.uint64_t(handle))
}

func LowerToExternalHistogram(value Histogram) uint64 {
	return uint64(FfiConverterHistogramINSTANCE.Lower(value))
}

type FfiDestroyerHistogram struct{}

func (_ FfiDestroyerHistogram) Destroy(value Histogram) {
	if val, ok := value.(*HistogramImpl); ok {
		val.Destroy()
	}
}

//export slatedb_uniffi_metrics_cgo_dispatchCallbackInterfaceHistogramMethod0
func slatedb_uniffi_metrics_cgo_dispatchCallbackInterfaceHistogramMethod0(uniffiHandle C.uint64_t, value C.double, uniffiOutReturn *C.void, callStatus *C.RustCallStatus) {
	handle := uint64(uniffiHandle)
	uniffiObj, ok := FfiConverterHistogramINSTANCE.handleMap.tryGet(handle)
	if !ok {
		panic(fmt.Errorf("no callback in handle map: %d", handle))
	}

	uniffiObj.Record(
		FfiConverterFloat64INSTANCE.Lift(value),
	)

}

var UniffiVTableCallbackInterfaceHistogramINSTANCE = C.UniffiVTableCallbackInterfaceHistogram{
	uniffiFree:  (C.UniffiCallbackInterfaceFree)(C.slatedb_uniffi_metrics_cgo_dispatchCallbackInterfaceHistogramFree),
	uniffiClone: (C.UniffiCallbackInterfaceClone)(C.slatedb_uniffi_metrics_cgo_dispatchCallbackInterfaceHistogramClone),
	record:      (C.UniffiCallbackInterfaceHistogramMethod0)(C.slatedb_uniffi_metrics_cgo_dispatchCallbackInterfaceHistogramMethod0),
}

//export slatedb_uniffi_metrics_cgo_dispatchCallbackInterfaceHistogramFree
func slatedb_uniffi_metrics_cgo_dispatchCallbackInterfaceHistogramFree(handle C.uint64_t) {
	FfiConverterHistogramINSTANCE.handleMap.remove(uint64(handle))
}

//export slatedb_uniffi_metrics_cgo_dispatchCallbackInterfaceHistogramClone
func slatedb_uniffi_metrics_cgo_dispatchCallbackInterfaceHistogramClone(handle C.uint64_t) C.uint64_t {
	val, ok := FfiConverterHistogramINSTANCE.handleMap.tryGet(uint64(handle))
	if !ok {
		panic(fmt.Errorf("no callback in handle map: %d", handle))
	}
	return C.uint64_t(FfiConverterHistogramINSTANCE.handleMap.insert(val))
}

func (c FfiConverterHistogram) register() {
	C.uniffi_slatedb_uniffi_fn_init_callback_vtable_histogram(&UniffiVTableCallbackInterfaceHistogramINSTANCE)
}

// Callback invoked for each emitted log record.
type LogCallback interface {
	// Handles one log record.
	Log(record LogRecord)
}

// Callback invoked for each emitted log record.
type LogCallbackImpl struct {
	ffiObject FfiObject
}

// Handles one log record.
func (_self *LogCallbackImpl) Log(record LogRecord) {
	_pointer := _self.ffiObject.incrementPointer("LogCallback")
	defer _self.ffiObject.decrementPointer()
	rustCall(func(_uniffiStatus *C.RustCallStatus) bool {
		C.uniffi_slatedb_uniffi_fn_method_logcallback_log(
			_pointer, FfiConverterLogRecordINSTANCE.Lower(record), _uniffiStatus)
		return false
	})
}
func (object *LogCallbackImpl) Destroy() {
	runtime.SetFinalizer(object, nil)
	object.ffiObject.destroy()
}

type FfiConverterLogCallback struct {
	handleMap *concurrentHandleMap[LogCallback]
}

var FfiConverterLogCallbackINSTANCE = FfiConverterLogCallback{
	handleMap: newConcurrentHandleMap[LogCallback](),
}

func (c FfiConverterLogCallback) Lift(handle C.uint64_t) LogCallback {
	if uint64(handle)&1 == 0 {
		// Rust-generated handle (even), construct a new object wrapping the handle
		result := &LogCallbackImpl{
			newFfiObject(
				handle,
				func(handle C.uint64_t, status *C.RustCallStatus) C.uint64_t {
					return C.uniffi_slatedb_uniffi_fn_clone_logcallback(handle, status)
				},
				func(handle C.uint64_t, status *C.RustCallStatus) {
					C.uniffi_slatedb_uniffi_fn_free_logcallback(handle, status)
				},
			),
		}
		runtime.SetFinalizer(result, (*LogCallbackImpl).Destroy)
		return result
	} else {
		// Go-generated handle (odd), retrieve from the handle map
		val, ok := c.handleMap.tryGet(uint64(handle))
		if !ok {
			panic(fmt.Errorf("no callback in handle map: %d", handle))
		}
		c.handleMap.remove(uint64(handle))
		return val
	}
}

func (c FfiConverterLogCallback) Read(reader io.Reader) LogCallback {
	return c.Lift(C.uint64_t(readUint64(reader)))
}

func (c FfiConverterLogCallback) Lower(value LogCallback) C.uint64_t {
	// TODO: this is bad - all synchronization from ObjectRuntime.go is discarded here,
	// because the handle will be decremented immediately after this function returns,
	// and someone will be left holding onto a non-locked handle.
	if val, ok := value.(*LogCallbackImpl); ok {
		// Rust-backed object, clone the handle
		handle := val.ffiObject.incrementPointer("LogCallback")
		defer val.ffiObject.decrementPointer()
		return handle
	} else {
		// Go-backed object, insert into handle map
		return C.uint64_t(c.handleMap.insert(value))
	}
}

func (c FfiConverterLogCallback) Write(writer io.Writer, value LogCallback) {
	writeUint64(writer, uint64(c.Lower(value)))
}

func LiftFromExternalLogCallback(handle uint64) LogCallback {
	return FfiConverterLogCallbackINSTANCE.Lift(C.uint64_t(handle))
}

func LowerToExternalLogCallback(value LogCallback) uint64 {
	return uint64(FfiConverterLogCallbackINSTANCE.Lower(value))
}

type FfiDestroyerLogCallback struct{}

func (_ FfiDestroyerLogCallback) Destroy(value LogCallback) {
	if val, ok := value.(*LogCallbackImpl); ok {
		val.Destroy()
	}
}

//export slatedb_uniffi_logging_cgo_dispatchCallbackInterfaceLogCallbackMethod0
func slatedb_uniffi_logging_cgo_dispatchCallbackInterfaceLogCallbackMethod0(uniffiHandle C.uint64_t, record C.RustBuffer, uniffiOutReturn *C.void, callStatus *C.RustCallStatus) {
	handle := uint64(uniffiHandle)
	uniffiObj, ok := FfiConverterLogCallbackINSTANCE.handleMap.tryGet(handle)
	if !ok {
		panic(fmt.Errorf("no callback in handle map: %d", handle))
	}

	uniffiObj.Log(
		FfiConverterLogRecordINSTANCE.Lift(GoRustBuffer{
			inner: record,
		}),
	)

}

var UniffiVTableCallbackInterfaceLogCallbackINSTANCE = C.UniffiVTableCallbackInterfaceLogCallback{
	uniffiFree:  (C.UniffiCallbackInterfaceFree)(C.slatedb_uniffi_logging_cgo_dispatchCallbackInterfaceLogCallbackFree),
	uniffiClone: (C.UniffiCallbackInterfaceClone)(C.slatedb_uniffi_logging_cgo_dispatchCallbackInterfaceLogCallbackClone),
	log:         (C.UniffiCallbackInterfaceLogCallbackMethod0)(C.slatedb_uniffi_logging_cgo_dispatchCallbackInterfaceLogCallbackMethod0),
}

//export slatedb_uniffi_logging_cgo_dispatchCallbackInterfaceLogCallbackFree
func slatedb_uniffi_logging_cgo_dispatchCallbackInterfaceLogCallbackFree(handle C.uint64_t) {
	FfiConverterLogCallbackINSTANCE.handleMap.remove(uint64(handle))
}

//export slatedb_uniffi_logging_cgo_dispatchCallbackInterfaceLogCallbackClone
func slatedb_uniffi_logging_cgo_dispatchCallbackInterfaceLogCallbackClone(handle C.uint64_t) C.uint64_t {
	val, ok := FfiConverterLogCallbackINSTANCE.handleMap.tryGet(uint64(handle))
	if !ok {
		panic(fmt.Errorf("no callback in handle map: %d", handle))
	}
	return C.uint64_t(FfiConverterLogCallbackINSTANCE.handleMap.insert(val))
}

func (c FfiConverterLogCallback) register() {
	C.uniffi_slatedb_uniffi_fn_init_callback_vtable_logcallback(&UniffiVTableCallbackInterfaceLogCallbackINSTANCE)
}

// Application-provided merge operator used by merge-enabled databases.
type MergeOperator interface {
	// Combines an existing value and a new merge operand into the next value.
	//
	// `existing_value` is `None` when the key has no visible base value.
	Merge(key []byte, existingValue *[]byte, operand []byte) ([]byte, error)
}

// Application-provided merge operator used by merge-enabled databases.
type MergeOperatorImpl struct {
	ffiObject FfiObject
}

// Combines an existing value and a new merge operand into the next value.
//
// `existing_value` is `None` when the key has no visible base value.
func (_self *MergeOperatorImpl) Merge(key []byte, existingValue *[]byte, operand []byte) ([]byte, error) {
	_pointer := _self.ffiObject.incrementPointer("MergeOperator")
	defer _self.ffiObject.decrementPointer()
	_uniffiRV, _uniffiErr := rustCallWithError[*MergeOperatorCallbackError](FfiConverterMergeOperatorCallbackError{}, func(_uniffiStatus *C.RustCallStatus) RustBufferI {
		return GoRustBuffer{
			inner: C.uniffi_slatedb_uniffi_fn_method_mergeoperator_merge(
				_pointer, FfiConverterBytesINSTANCE.Lower(key), FfiConverterOptionalBytesINSTANCE.Lower(existingValue), FfiConverterBytesINSTANCE.Lower(operand), _uniffiStatus),
		}
	})
	if _uniffiErr != nil {
		var _uniffiDefaultValue []byte
		return _uniffiDefaultValue, _uniffiErr
	} else {
		return FfiConverterBytesINSTANCE.Lift(_uniffiRV), nil
	}
}
func (object *MergeOperatorImpl) Destroy() {
	runtime.SetFinalizer(object, nil)
	object.ffiObject.destroy()
}

type FfiConverterMergeOperator struct {
	handleMap *concurrentHandleMap[MergeOperator]
}

var FfiConverterMergeOperatorINSTANCE = FfiConverterMergeOperator{
	handleMap: newConcurrentHandleMap[MergeOperator](),
}

func (c FfiConverterMergeOperator) Lift(handle C.uint64_t) MergeOperator {
	if uint64(handle)&1 == 0 {
		// Rust-generated handle (even), construct a new object wrapping the handle
		result := &MergeOperatorImpl{
			newFfiObject(
				handle,
				func(handle C.uint64_t, status *C.RustCallStatus) C.uint64_t {
					return C.uniffi_slatedb_uniffi_fn_clone_mergeoperator(handle, status)
				},
				func(handle C.uint64_t, status *C.RustCallStatus) {
					C.uniffi_slatedb_uniffi_fn_free_mergeoperator(handle, status)
				},
			),
		}
		runtime.SetFinalizer(result, (*MergeOperatorImpl).Destroy)
		return result
	} else {
		// Go-generated handle (odd), retrieve from the handle map
		val, ok := c.handleMap.tryGet(uint64(handle))
		if !ok {
			panic(fmt.Errorf("no callback in handle map: %d", handle))
		}
		c.handleMap.remove(uint64(handle))
		return val
	}
}

func (c FfiConverterMergeOperator) Read(reader io.Reader) MergeOperator {
	return c.Lift(C.uint64_t(readUint64(reader)))
}

func (c FfiConverterMergeOperator) Lower(value MergeOperator) C.uint64_t {
	// TODO: this is bad - all synchronization from ObjectRuntime.go is discarded here,
	// because the handle will be decremented immediately after this function returns,
	// and someone will be left holding onto a non-locked handle.
	if val, ok := value.(*MergeOperatorImpl); ok {
		// Rust-backed object, clone the handle
		handle := val.ffiObject.incrementPointer("MergeOperator")
		defer val.ffiObject.decrementPointer()
		return handle
	} else {
		// Go-backed object, insert into handle map
		return C.uint64_t(c.handleMap.insert(value))
	}
}

func (c FfiConverterMergeOperator) Write(writer io.Writer, value MergeOperator) {
	writeUint64(writer, uint64(c.Lower(value)))
}

func LiftFromExternalMergeOperator(handle uint64) MergeOperator {
	return FfiConverterMergeOperatorINSTANCE.Lift(C.uint64_t(handle))
}

func LowerToExternalMergeOperator(value MergeOperator) uint64 {
	return uint64(FfiConverterMergeOperatorINSTANCE.Lower(value))
}

type FfiDestroyerMergeOperator struct{}

func (_ FfiDestroyerMergeOperator) Destroy(value MergeOperator) {
	if val, ok := value.(*MergeOperatorImpl); ok {
		val.Destroy()
	}
}

//export slatedb_uniffi_merge_operator_cgo_dispatchCallbackInterfaceMergeOperatorMethod0
func slatedb_uniffi_merge_operator_cgo_dispatchCallbackInterfaceMergeOperatorMethod0(uniffiHandle C.uint64_t, key C.RustBuffer, existingValue C.RustBuffer, operand C.RustBuffer, uniffiOutReturn *C.RustBuffer, callStatus *C.RustCallStatus) {
	handle := uint64(uniffiHandle)
	uniffiObj, ok := FfiConverterMergeOperatorINSTANCE.handleMap.tryGet(handle)
	if !ok {
		panic(fmt.Errorf("no callback in handle map: %d", handle))
	}

	res, err :=
		uniffiObj.Merge(
			FfiConverterBytesINSTANCE.Lift(GoRustBuffer{
				inner: key,
			}),
			FfiConverterOptionalBytesINSTANCE.Lift(GoRustBuffer{
				inner: existingValue,
			}),
			FfiConverterBytesINSTANCE.Lift(GoRustBuffer{
				inner: operand,
			}),
		)

	if err != nil {
		var actualError *MergeOperatorCallbackError
		if errors.As(err, &actualError) {
			*callStatus = C.RustCallStatus{
				code:     C.int8_t(uniffiCallbackResultError),
				errorBuf: FfiConverterMergeOperatorCallbackErrorINSTANCE.Lower(actualError),
			}
		} else {
			*callStatus = C.RustCallStatus{
				code: C.int8_t(uniffiCallbackUnexpectedResultError),
			}
		}
		return
	}

	*uniffiOutReturn = FfiConverterBytesINSTANCE.Lower(res)
}

var UniffiVTableCallbackInterfaceMergeOperatorINSTANCE = C.UniffiVTableCallbackInterfaceMergeOperator{
	uniffiFree:  (C.UniffiCallbackInterfaceFree)(C.slatedb_uniffi_merge_operator_cgo_dispatchCallbackInterfaceMergeOperatorFree),
	uniffiClone: (C.UniffiCallbackInterfaceClone)(C.slatedb_uniffi_merge_operator_cgo_dispatchCallbackInterfaceMergeOperatorClone),
	merge:       (C.UniffiCallbackInterfaceMergeOperatorMethod0)(C.slatedb_uniffi_merge_operator_cgo_dispatchCallbackInterfaceMergeOperatorMethod0),
}

//export slatedb_uniffi_merge_operator_cgo_dispatchCallbackInterfaceMergeOperatorFree
func slatedb_uniffi_merge_operator_cgo_dispatchCallbackInterfaceMergeOperatorFree(handle C.uint64_t) {
	FfiConverterMergeOperatorINSTANCE.handleMap.remove(uint64(handle))
}

//export slatedb_uniffi_merge_operator_cgo_dispatchCallbackInterfaceMergeOperatorClone
func slatedb_uniffi_merge_operator_cgo_dispatchCallbackInterfaceMergeOperatorClone(handle C.uint64_t) C.uint64_t {
	val, ok := FfiConverterMergeOperatorINSTANCE.handleMap.tryGet(uint64(handle))
	if !ok {
		panic(fmt.Errorf("no callback in handle map: %d", handle))
	}
	return C.uint64_t(FfiConverterMergeOperatorINSTANCE.handleMap.insert(val))
}

func (c FfiConverterMergeOperator) register() {
	C.uniffi_slatedb_uniffi_fn_init_callback_vtable_mergeoperator(&UniffiVTableCallbackInterfaceMergeOperatorINSTANCE)
}

// Application-defined metrics recorder used to publish SlateDB metrics.
type MetricsRecorder interface {
	// Registers a monotonically increasing counter.
	RegisterCounter(name string, description *string, labels []MetricLabel) Counter
	// Registers a gauge.
	RegisterGauge(name string, description *string, labels []MetricLabel) Gauge
	// Registers an up/down counter.
	RegisterUpDownCounter(name string, description *string, labels []MetricLabel) UpDownCounter
	// Registers a histogram with explicit bucket boundaries.
	RegisterHistogram(name string, description *string, labels []MetricLabel, boundaries []float64) Histogram
}

// Application-defined metrics recorder used to publish SlateDB metrics.
type MetricsRecorderImpl struct {
	ffiObject FfiObject
}

// Registers a monotonically increasing counter.
func (_self *MetricsRecorderImpl) RegisterCounter(name string, description *string, labels []MetricLabel) Counter {
	_pointer := _self.ffiObject.incrementPointer("MetricsRecorder")
	defer _self.ffiObject.decrementPointer()
	return FfiConverterCounterINSTANCE.Lift(rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint64_t {
		return C.uniffi_slatedb_uniffi_fn_method_metricsrecorder_register_counter(
			_pointer, FfiConverterStringINSTANCE.Lower(name), FfiConverterOptionalStringINSTANCE.Lower(description), FfiConverterSequenceMetricLabelINSTANCE.Lower(labels), _uniffiStatus)
	}))
}

// Registers a gauge.
func (_self *MetricsRecorderImpl) RegisterGauge(name string, description *string, labels []MetricLabel) Gauge {
	_pointer := _self.ffiObject.incrementPointer("MetricsRecorder")
	defer _self.ffiObject.decrementPointer()
	return FfiConverterGaugeINSTANCE.Lift(rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint64_t {
		return C.uniffi_slatedb_uniffi_fn_method_metricsrecorder_register_gauge(
			_pointer, FfiConverterStringINSTANCE.Lower(name), FfiConverterOptionalStringINSTANCE.Lower(description), FfiConverterSequenceMetricLabelINSTANCE.Lower(labels), _uniffiStatus)
	}))
}

// Registers an up/down counter.
func (_self *MetricsRecorderImpl) RegisterUpDownCounter(name string, description *string, labels []MetricLabel) UpDownCounter {
	_pointer := _self.ffiObject.incrementPointer("MetricsRecorder")
	defer _self.ffiObject.decrementPointer()
	return FfiConverterUpDownCounterINSTANCE.Lift(rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint64_t {
		return C.uniffi_slatedb_uniffi_fn_method_metricsrecorder_register_up_down_counter(
			_pointer, FfiConverterStringINSTANCE.Lower(name), FfiConverterOptionalStringINSTANCE.Lower(description), FfiConverterSequenceMetricLabelINSTANCE.Lower(labels), _uniffiStatus)
	}))
}

// Registers a histogram with explicit bucket boundaries.
func (_self *MetricsRecorderImpl) RegisterHistogram(name string, description *string, labels []MetricLabel, boundaries []float64) Histogram {
	_pointer := _self.ffiObject.incrementPointer("MetricsRecorder")
	defer _self.ffiObject.decrementPointer()
	return FfiConverterHistogramINSTANCE.Lift(rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint64_t {
		return C.uniffi_slatedb_uniffi_fn_method_metricsrecorder_register_histogram(
			_pointer, FfiConverterStringINSTANCE.Lower(name), FfiConverterOptionalStringINSTANCE.Lower(description), FfiConverterSequenceMetricLabelINSTANCE.Lower(labels), FfiConverterSequenceFloat64INSTANCE.Lower(boundaries), _uniffiStatus)
	}))
}
func (object *MetricsRecorderImpl) Destroy() {
	runtime.SetFinalizer(object, nil)
	object.ffiObject.destroy()
}

type FfiConverterMetricsRecorder struct {
	handleMap *concurrentHandleMap[MetricsRecorder]
}

var FfiConverterMetricsRecorderINSTANCE = FfiConverterMetricsRecorder{
	handleMap: newConcurrentHandleMap[MetricsRecorder](),
}

func (c FfiConverterMetricsRecorder) Lift(handle C.uint64_t) MetricsRecorder {
	if uint64(handle)&1 == 0 {
		// Rust-generated handle (even), construct a new object wrapping the handle
		result := &MetricsRecorderImpl{
			newFfiObject(
				handle,
				func(handle C.uint64_t, status *C.RustCallStatus) C.uint64_t {
					return C.uniffi_slatedb_uniffi_fn_clone_metricsrecorder(handle, status)
				},
				func(handle C.uint64_t, status *C.RustCallStatus) {
					C.uniffi_slatedb_uniffi_fn_free_metricsrecorder(handle, status)
				},
			),
		}
		runtime.SetFinalizer(result, (*MetricsRecorderImpl).Destroy)
		return result
	} else {
		// Go-generated handle (odd), retrieve from the handle map
		val, ok := c.handleMap.tryGet(uint64(handle))
		if !ok {
			panic(fmt.Errorf("no callback in handle map: %d", handle))
		}
		c.handleMap.remove(uint64(handle))
		return val
	}
}

func (c FfiConverterMetricsRecorder) Read(reader io.Reader) MetricsRecorder {
	return c.Lift(C.uint64_t(readUint64(reader)))
}

func (c FfiConverterMetricsRecorder) Lower(value MetricsRecorder) C.uint64_t {
	// TODO: this is bad - all synchronization from ObjectRuntime.go is discarded here,
	// because the handle will be decremented immediately after this function returns,
	// and someone will be left holding onto a non-locked handle.
	if val, ok := value.(*MetricsRecorderImpl); ok {
		// Rust-backed object, clone the handle
		handle := val.ffiObject.incrementPointer("MetricsRecorder")
		defer val.ffiObject.decrementPointer()
		return handle
	} else {
		// Go-backed object, insert into handle map
		return C.uint64_t(c.handleMap.insert(value))
	}
}

func (c FfiConverterMetricsRecorder) Write(writer io.Writer, value MetricsRecorder) {
	writeUint64(writer, uint64(c.Lower(value)))
}

func LiftFromExternalMetricsRecorder(handle uint64) MetricsRecorder {
	return FfiConverterMetricsRecorderINSTANCE.Lift(C.uint64_t(handle))
}

func LowerToExternalMetricsRecorder(value MetricsRecorder) uint64 {
	return uint64(FfiConverterMetricsRecorderINSTANCE.Lower(value))
}

type FfiDestroyerMetricsRecorder struct{}

func (_ FfiDestroyerMetricsRecorder) Destroy(value MetricsRecorder) {
	if val, ok := value.(*MetricsRecorderImpl); ok {
		val.Destroy()
	}
}

//export slatedb_uniffi_metrics_cgo_dispatchCallbackInterfaceMetricsRecorderMethod0
func slatedb_uniffi_metrics_cgo_dispatchCallbackInterfaceMetricsRecorderMethod0(uniffiHandle C.uint64_t, name C.RustBuffer, description C.RustBuffer, labels C.RustBuffer, uniffiOutReturn *C.uint64_t, callStatus *C.RustCallStatus) {
	handle := uint64(uniffiHandle)
	uniffiObj, ok := FfiConverterMetricsRecorderINSTANCE.handleMap.tryGet(handle)
	if !ok {
		panic(fmt.Errorf("no callback in handle map: %d", handle))
	}

	res :=
		uniffiObj.RegisterCounter(
			FfiConverterStringINSTANCE.Lift(GoRustBuffer{
				inner: name,
			}),
			FfiConverterOptionalStringINSTANCE.Lift(GoRustBuffer{
				inner: description,
			}),
			FfiConverterSequenceMetricLabelINSTANCE.Lift(GoRustBuffer{
				inner: labels,
			}),
		)

	*uniffiOutReturn = FfiConverterCounterINSTANCE.Lower(res)
}

//export slatedb_uniffi_metrics_cgo_dispatchCallbackInterfaceMetricsRecorderMethod1
func slatedb_uniffi_metrics_cgo_dispatchCallbackInterfaceMetricsRecorderMethod1(uniffiHandle C.uint64_t, name C.RustBuffer, description C.RustBuffer, labels C.RustBuffer, uniffiOutReturn *C.uint64_t, callStatus *C.RustCallStatus) {
	handle := uint64(uniffiHandle)
	uniffiObj, ok := FfiConverterMetricsRecorderINSTANCE.handleMap.tryGet(handle)
	if !ok {
		panic(fmt.Errorf("no callback in handle map: %d", handle))
	}

	res :=
		uniffiObj.RegisterGauge(
			FfiConverterStringINSTANCE.Lift(GoRustBuffer{
				inner: name,
			}),
			FfiConverterOptionalStringINSTANCE.Lift(GoRustBuffer{
				inner: description,
			}),
			FfiConverterSequenceMetricLabelINSTANCE.Lift(GoRustBuffer{
				inner: labels,
			}),
		)

	*uniffiOutReturn = FfiConverterGaugeINSTANCE.Lower(res)
}

//export slatedb_uniffi_metrics_cgo_dispatchCallbackInterfaceMetricsRecorderMethod2
func slatedb_uniffi_metrics_cgo_dispatchCallbackInterfaceMetricsRecorderMethod2(uniffiHandle C.uint64_t, name C.RustBuffer, description C.RustBuffer, labels C.RustBuffer, uniffiOutReturn *C.uint64_t, callStatus *C.RustCallStatus) {
	handle := uint64(uniffiHandle)
	uniffiObj, ok := FfiConverterMetricsRecorderINSTANCE.handleMap.tryGet(handle)
	if !ok {
		panic(fmt.Errorf("no callback in handle map: %d", handle))
	}

	res :=
		uniffiObj.RegisterUpDownCounter(
			FfiConverterStringINSTANCE.Lift(GoRustBuffer{
				inner: name,
			}),
			FfiConverterOptionalStringINSTANCE.Lift(GoRustBuffer{
				inner: description,
			}),
			FfiConverterSequenceMetricLabelINSTANCE.Lift(GoRustBuffer{
				inner: labels,
			}),
		)

	*uniffiOutReturn = FfiConverterUpDownCounterINSTANCE.Lower(res)
}

//export slatedb_uniffi_metrics_cgo_dispatchCallbackInterfaceMetricsRecorderMethod3
func slatedb_uniffi_metrics_cgo_dispatchCallbackInterfaceMetricsRecorderMethod3(uniffiHandle C.uint64_t, name C.RustBuffer, description C.RustBuffer, labels C.RustBuffer, boundaries C.RustBuffer, uniffiOutReturn *C.uint64_t, callStatus *C.RustCallStatus) {
	handle := uint64(uniffiHandle)
	uniffiObj, ok := FfiConverterMetricsRecorderINSTANCE.handleMap.tryGet(handle)
	if !ok {
		panic(fmt.Errorf("no callback in handle map: %d", handle))
	}

	res :=
		uniffiObj.RegisterHistogram(
			FfiConverterStringINSTANCE.Lift(GoRustBuffer{
				inner: name,
			}),
			FfiConverterOptionalStringINSTANCE.Lift(GoRustBuffer{
				inner: description,
			}),
			FfiConverterSequenceMetricLabelINSTANCE.Lift(GoRustBuffer{
				inner: labels,
			}),
			FfiConverterSequenceFloat64INSTANCE.Lift(GoRustBuffer{
				inner: boundaries,
			}),
		)

	*uniffiOutReturn = FfiConverterHistogramINSTANCE.Lower(res)
}

var UniffiVTableCallbackInterfaceMetricsRecorderINSTANCE = C.UniffiVTableCallbackInterfaceMetricsRecorder{
	uniffiFree:            (C.UniffiCallbackInterfaceFree)(C.slatedb_uniffi_metrics_cgo_dispatchCallbackInterfaceMetricsRecorderFree),
	uniffiClone:           (C.UniffiCallbackInterfaceClone)(C.slatedb_uniffi_metrics_cgo_dispatchCallbackInterfaceMetricsRecorderClone),
	registerCounter:       (C.UniffiCallbackInterfaceMetricsRecorderMethod0)(C.slatedb_uniffi_metrics_cgo_dispatchCallbackInterfaceMetricsRecorderMethod0),
	registerGauge:         (C.UniffiCallbackInterfaceMetricsRecorderMethod1)(C.slatedb_uniffi_metrics_cgo_dispatchCallbackInterfaceMetricsRecorderMethod1),
	registerUpDownCounter: (C.UniffiCallbackInterfaceMetricsRecorderMethod2)(C.slatedb_uniffi_metrics_cgo_dispatchCallbackInterfaceMetricsRecorderMethod2),
	registerHistogram:     (C.UniffiCallbackInterfaceMetricsRecorderMethod3)(C.slatedb_uniffi_metrics_cgo_dispatchCallbackInterfaceMetricsRecorderMethod3),
}

//export slatedb_uniffi_metrics_cgo_dispatchCallbackInterfaceMetricsRecorderFree
func slatedb_uniffi_metrics_cgo_dispatchCallbackInterfaceMetricsRecorderFree(handle C.uint64_t) {
	FfiConverterMetricsRecorderINSTANCE.handleMap.remove(uint64(handle))
}

//export slatedb_uniffi_metrics_cgo_dispatchCallbackInterfaceMetricsRecorderClone
func slatedb_uniffi_metrics_cgo_dispatchCallbackInterfaceMetricsRecorderClone(handle C.uint64_t) C.uint64_t {
	val, ok := FfiConverterMetricsRecorderINSTANCE.handleMap.tryGet(uint64(handle))
	if !ok {
		panic(fmt.Errorf("no callback in handle map: %d", handle))
	}
	return C.uint64_t(FfiConverterMetricsRecorderINSTANCE.handleMap.insert(val))
}

func (c FfiConverterMetricsRecorder) register() {
	C.uniffi_slatedb_uniffi_fn_init_callback_vtable_metricsrecorder(&UniffiVTableCallbackInterfaceMetricsRecorderINSTANCE)
}

// Object store handle used when opening databases, readers, and WAL readers.
type ObjectStoreInterface interface {
}

// Object store handle used when opening databases, readers, and WAL readers.
type ObjectStore struct {
	ffiObject FfiObject
}

// Builds an object store from environment configuration.
//
// When `env_file` is provided, environment variables are loaded from that
// file before constructing the store.
func ObjectStoreFromEnv(envFile *string) (*ObjectStore, error) {
	_uniffiRV, _uniffiErr := rustCallWithError[*Error](FfiConverterError{}, func(_uniffiStatus *C.RustCallStatus) C.uint64_t {
		return C.uniffi_slatedb_uniffi_fn_constructor_objectstore_from_env(FfiConverterOptionalStringINSTANCE.Lower(envFile), _uniffiStatus)
	})
	if _uniffiErr != nil {
		var _uniffiDefaultValue *ObjectStore
		return _uniffiDefaultValue, _uniffiErr
	} else {
		return FfiConverterObjectStoreINSTANCE.Lift(_uniffiRV), nil
	}
}

// Resolves an object store from a URL understood by SlateDB.
func ObjectStoreResolve(url string) (*ObjectStore, error) {
	_uniffiRV, _uniffiErr := rustCallWithError[*Error](FfiConverterError{}, func(_uniffiStatus *C.RustCallStatus) C.uint64_t {
		return C.uniffi_slatedb_uniffi_fn_constructor_objectstore_resolve(FfiConverterStringINSTANCE.Lower(url), _uniffiStatus)
	})
	if _uniffiErr != nil {
		var _uniffiDefaultValue *ObjectStore
		return _uniffiDefaultValue, _uniffiErr
	} else {
		return FfiConverterObjectStoreINSTANCE.Lift(_uniffiRV), nil
	}
}

// Resolves an object store from a URL, like `resolve`, and applies
// `options` to it.
//
// Option keys are the `object_store` crate's config keys, for example
// `aws_access_key_id`, `aws_secret_access_key`, `aws_session_token`, and
// `aws_region` for S3. Keys are case-insensitive. An option overrides an
// environment variable with the same key. The options apply only to this
// store. They do not change the process environment.
//
// Returns an error if a key is not a valid config key for an S3, Azure,
// or GCS URL. Options for other URLs are ignored.
func ObjectStoreResolveWithOptions(url string, options map[string]string) (*ObjectStore, error) {
	_uniffiRV, _uniffiErr := rustCallWithError[*Error](FfiConverterError{}, func(_uniffiStatus *C.RustCallStatus) C.uint64_t {
		return C.uniffi_slatedb_uniffi_fn_constructor_objectstore_resolve_with_options(FfiConverterStringINSTANCE.Lower(url), FfiConverterMapStringStringINSTANCE.Lower(options), _uniffiStatus)
	})
	if _uniffiErr != nil {
		var _uniffiDefaultValue *ObjectStore
		return _uniffiDefaultValue, _uniffiErr
	} else {
		return FfiConverterObjectStoreINSTANCE.Lift(_uniffiRV), nil
	}
}

func (object *ObjectStore) Destroy() {
	runtime.SetFinalizer(object, nil)
	object.ffiObject.destroy()
}

type FfiConverterObjectStore struct{}

var FfiConverterObjectStoreINSTANCE = FfiConverterObjectStore{}

func (c FfiConverterObjectStore) Lift(handle C.uint64_t) *ObjectStore {
	result := &ObjectStore{
		newFfiObject(
			handle,
			func(handle C.uint64_t, status *C.RustCallStatus) C.uint64_t {
				return C.uniffi_slatedb_uniffi_fn_clone_objectstore(handle, status)
			},
			func(handle C.uint64_t, status *C.RustCallStatus) {
				C.uniffi_slatedb_uniffi_fn_free_objectstore(handle, status)
			},
		),
	}
	runtime.SetFinalizer(result, (*ObjectStore).Destroy)
	return result
}

func (c FfiConverterObjectStore) Read(reader io.Reader) *ObjectStore {
	return c.Lift(C.uint64_t(readUint64(reader)))
}

func (c FfiConverterObjectStore) Lower(value *ObjectStore) C.uint64_t {
	// TODO: this is bad - all synchronization from ObjectRuntime.go is discarded here,
	// because the handle will be decremented immediately after this function returns,
	// and someone will be left holding onto a non-locked handle.
	handle := value.ffiObject.incrementPointer("*ObjectStore")
	defer value.ffiObject.decrementPointer()
	return handle
}

func (c FfiConverterObjectStore) Write(writer io.Writer, value *ObjectStore) {
	writeUint64(writer, uint64(c.Lower(value)))
}

func LiftFromExternalObjectStore(handle uint64) *ObjectStore {
	return FfiConverterObjectStoreINSTANCE.Lift(C.uint64_t(handle))
}

func LowerToExternalObjectStore(value *ObjectStore) uint64 {
	return uint64(FfiConverterObjectStoreINSTANCE.Lower(value))
}

type FfiDestroyerObjectStore struct{}

func (_ FfiDestroyerObjectStore) Destroy(value *ObjectStore) {
	value.Destroy()
}

// Builds an [`ObjectStore`] through the same builder shape the `object_store`
// crate itself uses, for callers that need finer control than
// `ObjectStore::resolve` or `ObjectStore::from_env`.
//
// Mirrors `from_env`, `with_url`, and `with_config` from the crate's
// provider builders (`AmazonS3Builder`, `MicrosoftAzureBuilder`,
// `GoogleCloudStorageBuilder`). More esoteric setters (for example
// `with_service_account_path`) are left out; reach them indirectly through
// `with_config` instead. Config keys match the corresponding `object_store`
// crate config keys (for example `access_key_id`, `secret_access_key`,
// `bucket`, `region` for S3; `account_name`, `access_key`, `container_name`
// for Azure; `service_account`, `bucket` for GCS). `Local` accepts only a
// `local_path` entry naming the root directory. `InMemory` ignores all
// config entries.
//
// Builders are single-use: calling [`ObjectStoreBuilder::build`] consumes
// the builder.
type ObjectStoreBuilderInterface interface {
	// Builds the configured object store, consuming this builder.
	Build() (*ObjectStore, error)
	// Sets a single provider-specific configuration entry.
	WithConfig(key string, value string) error
	// Applies provider-specific configuration parsed out of `url`.
	WithUrl(url string) error
}

// Builds an [`ObjectStore`] through the same builder shape the `object_store`
// crate itself uses, for callers that need finer control than
// `ObjectStore::resolve` or `ObjectStore::from_env`.
//
// Mirrors `from_env`, `with_url`, and `with_config` from the crate's
// provider builders (`AmazonS3Builder`, `MicrosoftAzureBuilder`,
// `GoogleCloudStorageBuilder`). More esoteric setters (for example
// `with_service_account_path`) are left out; reach them indirectly through
// `with_config` instead. Config keys match the corresponding `object_store`
// crate config keys (for example `access_key_id`, `secret_access_key`,
// `bucket`, `region` for S3; `account_name`, `access_key`, `container_name`
// for Azure; `service_account`, `bucket` for GCS). `Local` accepts only a
// `local_path` entry naming the root directory. `InMemory` ignores all
// config entries.
//
// Builders are single-use: calling [`ObjectStoreBuilder::build`] consumes
// the builder.
type ObjectStoreBuilder struct {
	ffiObject FfiObject
}

// Creates an empty builder for `store_type`.
func NewObjectStoreBuilder(storeType ObjectStoreType) *ObjectStoreBuilder {
	return FfiConverterObjectStoreBuilderINSTANCE.Lift(rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint64_t {
		return C.uniffi_slatedb_uniffi_fn_constructor_objectstorebuilder_new(FfiConverterObjectStoreTypeINSTANCE.Lower(storeType), _uniffiStatus)
	}))
}

// Creates a builder for `store_type`, seeded from environment variables
// the same way the `object_store` crate's own `from_env` builders are.
func ObjectStoreBuilderFromEnv(storeType ObjectStoreType) *ObjectStoreBuilder {
	return FfiConverterObjectStoreBuilderINSTANCE.Lift(rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint64_t {
		return C.uniffi_slatedb_uniffi_fn_constructor_objectstorebuilder_from_env(FfiConverterObjectStoreTypeINSTANCE.Lower(storeType), _uniffiStatus)
	}))
}

// Creates a builder by inferring the provider from `url`'s scheme (for
// example `s3://`, `gs://`, `az://`, `file://`, `memory://`), the same
// way `ObjectStore::resolve` does, then applies `url` via `with_url`.
//
// Returns an error if `url` cannot be parsed or its scheme does not map
// to one of the supported providers.
func ObjectStoreBuilderFromUrl(url string) (*ObjectStoreBuilder, error) {
	_uniffiRV, _uniffiErr := rustCallWithError[*Error](FfiConverterError{}, func(_uniffiStatus *C.RustCallStatus) C.uint64_t {
		return C.uniffi_slatedb_uniffi_fn_constructor_objectstorebuilder_from_url(FfiConverterStringINSTANCE.Lower(url), _uniffiStatus)
	})
	if _uniffiErr != nil {
		var _uniffiDefaultValue *ObjectStoreBuilder
		return _uniffiDefaultValue, _uniffiErr
	} else {
		return FfiConverterObjectStoreBuilderINSTANCE.Lift(_uniffiRV), nil
	}
}

// Builds the configured object store, consuming this builder.
func (_self *ObjectStoreBuilder) Build() (*ObjectStore, error) {
	_pointer := _self.ffiObject.incrementPointer("*ObjectStoreBuilder")
	defer _self.ffiObject.decrementPointer()
	_uniffiRV, _uniffiErr := rustCallWithError[*Error](FfiConverterError{}, func(_uniffiStatus *C.RustCallStatus) C.uint64_t {
		return C.uniffi_slatedb_uniffi_fn_method_objectstorebuilder_build(
			_pointer, _uniffiStatus)
	})
	if _uniffiErr != nil {
		var _uniffiDefaultValue *ObjectStore
		return _uniffiDefaultValue, _uniffiErr
	} else {
		return FfiConverterObjectStoreINSTANCE.Lift(_uniffiRV), nil
	}
}

// Sets a single provider-specific configuration entry.
func (_self *ObjectStoreBuilder) WithConfig(key string, value string) error {
	_pointer := _self.ffiObject.incrementPointer("*ObjectStoreBuilder")
	defer _self.ffiObject.decrementPointer()
	_, _uniffiErr := rustCallWithError[*Error](FfiConverterError{}, func(_uniffiStatus *C.RustCallStatus) bool {
		C.uniffi_slatedb_uniffi_fn_method_objectstorebuilder_with_config(
			_pointer, FfiConverterStringINSTANCE.Lower(key), FfiConverterStringINSTANCE.Lower(value), _uniffiStatus)
		return false
	})
	return _uniffiErr.AsError()
}

// Applies provider-specific configuration parsed out of `url`.
func (_self *ObjectStoreBuilder) WithUrl(url string) error {
	_pointer := _self.ffiObject.incrementPointer("*ObjectStoreBuilder")
	defer _self.ffiObject.decrementPointer()
	_, _uniffiErr := rustCallWithError[*Error](FfiConverterError{}, func(_uniffiStatus *C.RustCallStatus) bool {
		C.uniffi_slatedb_uniffi_fn_method_objectstorebuilder_with_url(
			_pointer, FfiConverterStringINSTANCE.Lower(url), _uniffiStatus)
		return false
	})
	return _uniffiErr.AsError()
}
func (object *ObjectStoreBuilder) Destroy() {
	runtime.SetFinalizer(object, nil)
	object.ffiObject.destroy()
}

type FfiConverterObjectStoreBuilder struct{}

var FfiConverterObjectStoreBuilderINSTANCE = FfiConverterObjectStoreBuilder{}

func (c FfiConverterObjectStoreBuilder) Lift(handle C.uint64_t) *ObjectStoreBuilder {
	result := &ObjectStoreBuilder{
		newFfiObject(
			handle,
			func(handle C.uint64_t, status *C.RustCallStatus) C.uint64_t {
				return C.uniffi_slatedb_uniffi_fn_clone_objectstorebuilder(handle, status)
			},
			func(handle C.uint64_t, status *C.RustCallStatus) {
				C.uniffi_slatedb_uniffi_fn_free_objectstorebuilder(handle, status)
			},
		),
	}
	runtime.SetFinalizer(result, (*ObjectStoreBuilder).Destroy)
	return result
}

func (c FfiConverterObjectStoreBuilder) Read(reader io.Reader) *ObjectStoreBuilder {
	return c.Lift(C.uint64_t(readUint64(reader)))
}

func (c FfiConverterObjectStoreBuilder) Lower(value *ObjectStoreBuilder) C.uint64_t {
	// TODO: this is bad - all synchronization from ObjectRuntime.go is discarded here,
	// because the handle will be decremented immediately after this function returns,
	// and someone will be left holding onto a non-locked handle.
	handle := value.ffiObject.incrementPointer("*ObjectStoreBuilder")
	defer value.ffiObject.decrementPointer()
	return handle
}

func (c FfiConverterObjectStoreBuilder) Write(writer io.Writer, value *ObjectStoreBuilder) {
	writeUint64(writer, uint64(c.Lower(value)))
}

func LiftFromExternalObjectStoreBuilder(handle uint64) *ObjectStoreBuilder {
	return FfiConverterObjectStoreBuilderINSTANCE.Lift(C.uint64_t(handle))
}

func LowerToExternalObjectStoreBuilder(value *ObjectStoreBuilder) uint64 {
	return uint64(FfiConverterObjectStoreBuilderINSTANCE.Lower(value))
}

type FfiDestroyerObjectStoreBuilder struct{}

func (_ FfiDestroyerObjectStoreBuilder) Destroy(value *ObjectStoreBuilder) {
	value.Destroy()
}

// Builds an [`ObjectStore`] that keeps a local copy of the compacted SSTs of
// one database, so that the database reads them from local disk. WAL SSTs,
// manifests, and all other objects stay in the wrapped store only.
//
// Give the built store to `DbBuilder`, `DbReaderBuilder`, or `AdminBuilder`
// in place of the wrapped store.
//
// One mirror serves one database. Build it once, and use the same store each
// time you open that database. Each mirror locks its own local directory. The
// lock stays until the store and all handles opened with it are released.
// The mirror does not remove SSTs to free disk space, so the local volume
// must hold the whole database.
//
// Create a clone with the wrapped store, not with a mirror. Then open the
// clone with its own mirror.
//
// Builders are single-use: calling [`ObjectStoreMirrorBuilder::build`]
// consumes the builder.
type ObjectStoreMirrorBuilderInterface interface {
	// Creates the local directory if necessary, locks it, and loads the local
	// copies that it holds. Consumes this builder.
	//
	// Fails with `Error::Unavailable` if the directory is locked by another
	// mirror, or if local I/O fails.
	Build() (*ObjectStore, error)
	// Sets how often the mirror reads the compaction state, to download the
	// output of active compactions before a manifest adds it. `None` disables
	// these reads. Then a manifest downloads the whole output of a compaction
	// before the caller gets the manifest. The default is 5000 (5 seconds).
	WithCompactionsPollIntervalMs(intervalMs *uint64) error
	// Sets the maximum number of concurrent SST downloads. The value must be
	// greater than zero. The default is 8.
	WithDownloadConcurrency(concurrency uint64) error
	// Sets how many times the mirror retries a transient error of a download
	// or a scan listing. The default, `None`, retries without a limit.
	WithMaxRetries(maxRetries *uint32) error
	// Sets the interval of the scan that removes local copies of SSTs that
	// are no longer in the wrapped store. For example, a garbage collector in
	// another process can delete them. The value must be greater than zero.
	// `None` disables the scan. The default is 600000 (10 minutes).
	//
	// The scan needs strongly consistent reads, writes, deletes, and listings
	// from the wrapped store. If the store does not give them, disable the
	// scan.
	WithRemoteScanIntervalMs(intervalMs *uint64) error
	// Sets the filter that selects the segments to keep on local disk. See
	// [`SegmentFilter`] for when the mirror asks it and what its answers do.
	// Without a filter, the mirror keeps all segments.
	WithSegmentFilter(filter SegmentFilter) error
	// Sets the clock for retry backoff, the scan, the compaction state reads,
	// and the last-modified time of mirrored writes.
	WithSystemClock(clock *SystemClock) error
}

// Builds an [`ObjectStore`] that keeps a local copy of the compacted SSTs of
// one database, so that the database reads them from local disk. WAL SSTs,
// manifests, and all other objects stay in the wrapped store only.
//
// Give the built store to `DbBuilder`, `DbReaderBuilder`, or `AdminBuilder`
// in place of the wrapped store.
//
// One mirror serves one database. Build it once, and use the same store each
// time you open that database. Each mirror locks its own local directory. The
// lock stays until the store and all handles opened with it are released.
// The mirror does not remove SSTs to free disk space, so the local volume
// must hold the whole database.
//
// Create a clone with the wrapped store, not with a mirror. Then open the
// clone with its own mirror.
//
// Builders are single-use: calling [`ObjectStoreMirrorBuilder::build`]
// consumes the builder.
type ObjectStoreMirrorBuilder struct {
	ffiObject FfiObject
}

// Creates a builder for a mirror of `object_store` in the local directory
// `local_dir`.
func NewObjectStoreMirrorBuilder(localDir string, objectStore *ObjectStore) *ObjectStoreMirrorBuilder {
	return FfiConverterObjectStoreMirrorBuilderINSTANCE.Lift(rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint64_t {
		return C.uniffi_slatedb_uniffi_fn_constructor_objectstoremirrorbuilder_new(FfiConverterStringINSTANCE.Lower(localDir), FfiConverterObjectStoreINSTANCE.Lower(objectStore), _uniffiStatus)
	}))
}

// Creates the local directory if necessary, locks it, and loads the local
// copies that it holds. Consumes this builder.
//
// Fails with `Error::Unavailable` if the directory is locked by another
// mirror, or if local I/O fails.
func (_self *ObjectStoreMirrorBuilder) Build() (*ObjectStore, error) {
	_pointer := _self.ffiObject.incrementPointer("*ObjectStoreMirrorBuilder")
	defer _self.ffiObject.decrementPointer()
	res, err := uniffiRustCallAsync[*Error](
		FfiConverterErrorINSTANCE,
		// completeFn
		func(handle C.uint64_t, status *C.RustCallStatus) C.uint64_t {
			res := C.ffi_slatedb_uniffi_rust_future_complete_u64(handle, status)
			return res
		},
		// liftFn
		func(ffi C.uint64_t) *ObjectStore {
			return FfiConverterObjectStoreINSTANCE.Lift(ffi)
		},
		C.uniffi_slatedb_uniffi_fn_method_objectstoremirrorbuilder_build(
			_pointer),
		// pollFn
		func(handle C.uint64_t, continuation C.UniffiRustFutureContinuationCallback, data C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_poll_u64(handle, continuation, data)
		},
		// freeFn
		func(handle C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_free_u64(handle)
		},
	)

	if err == nil {
		return res, nil
	}

	return res, err
}

// Sets how often the mirror reads the compaction state, to download the
// output of active compactions before a manifest adds it. `None` disables
// these reads. Then a manifest downloads the whole output of a compaction
// before the caller gets the manifest. The default is 5000 (5 seconds).
func (_self *ObjectStoreMirrorBuilder) WithCompactionsPollIntervalMs(intervalMs *uint64) error {
	_pointer := _self.ffiObject.incrementPointer("*ObjectStoreMirrorBuilder")
	defer _self.ffiObject.decrementPointer()
	_, _uniffiErr := rustCallWithError[*Error](FfiConverterError{}, func(_uniffiStatus *C.RustCallStatus) bool {
		C.uniffi_slatedb_uniffi_fn_method_objectstoremirrorbuilder_with_compactions_poll_interval_ms(
			_pointer, FfiConverterOptionalUint64INSTANCE.Lower(intervalMs), _uniffiStatus)
		return false
	})
	return _uniffiErr.AsError()
}

// Sets the maximum number of concurrent SST downloads. The value must be
// greater than zero. The default is 8.
func (_self *ObjectStoreMirrorBuilder) WithDownloadConcurrency(concurrency uint64) error {
	_pointer := _self.ffiObject.incrementPointer("*ObjectStoreMirrorBuilder")
	defer _self.ffiObject.decrementPointer()
	_, _uniffiErr := rustCallWithError[*Error](FfiConverterError{}, func(_uniffiStatus *C.RustCallStatus) bool {
		C.uniffi_slatedb_uniffi_fn_method_objectstoremirrorbuilder_with_download_concurrency(
			_pointer, FfiConverterUint64INSTANCE.Lower(concurrency), _uniffiStatus)
		return false
	})
	return _uniffiErr.AsError()
}

// Sets how many times the mirror retries a transient error of a download
// or a scan listing. The default, `None`, retries without a limit.
func (_self *ObjectStoreMirrorBuilder) WithMaxRetries(maxRetries *uint32) error {
	_pointer := _self.ffiObject.incrementPointer("*ObjectStoreMirrorBuilder")
	defer _self.ffiObject.decrementPointer()
	_, _uniffiErr := rustCallWithError[*Error](FfiConverterError{}, func(_uniffiStatus *C.RustCallStatus) bool {
		C.uniffi_slatedb_uniffi_fn_method_objectstoremirrorbuilder_with_max_retries(
			_pointer, FfiConverterOptionalUint32INSTANCE.Lower(maxRetries), _uniffiStatus)
		return false
	})
	return _uniffiErr.AsError()
}

// Sets the interval of the scan that removes local copies of SSTs that
// are no longer in the wrapped store. For example, a garbage collector in
// another process can delete them. The value must be greater than zero.
// `None` disables the scan. The default is 600000 (10 minutes).
//
// The scan needs strongly consistent reads, writes, deletes, and listings
// from the wrapped store. If the store does not give them, disable the
// scan.
func (_self *ObjectStoreMirrorBuilder) WithRemoteScanIntervalMs(intervalMs *uint64) error {
	_pointer := _self.ffiObject.incrementPointer("*ObjectStoreMirrorBuilder")
	defer _self.ffiObject.decrementPointer()
	_, _uniffiErr := rustCallWithError[*Error](FfiConverterError{}, func(_uniffiStatus *C.RustCallStatus) bool {
		C.uniffi_slatedb_uniffi_fn_method_objectstoremirrorbuilder_with_remote_scan_interval_ms(
			_pointer, FfiConverterOptionalUint64INSTANCE.Lower(intervalMs), _uniffiStatus)
		return false
	})
	return _uniffiErr.AsError()
}

// Sets the filter that selects the segments to keep on local disk. See
// [`SegmentFilter`] for when the mirror asks it and what its answers do.
// Without a filter, the mirror keeps all segments.
func (_self *ObjectStoreMirrorBuilder) WithSegmentFilter(filter SegmentFilter) error {
	_pointer := _self.ffiObject.incrementPointer("*ObjectStoreMirrorBuilder")
	defer _self.ffiObject.decrementPointer()
	_, _uniffiErr := rustCallWithError[*Error](FfiConverterError{}, func(_uniffiStatus *C.RustCallStatus) bool {
		C.uniffi_slatedb_uniffi_fn_method_objectstoremirrorbuilder_with_segment_filter(
			_pointer, FfiConverterSegmentFilterINSTANCE.Lower(filter), _uniffiStatus)
		return false
	})
	return _uniffiErr.AsError()
}

// Sets the clock for retry backoff, the scan, the compaction state reads,
// and the last-modified time of mirrored writes.
func (_self *ObjectStoreMirrorBuilder) WithSystemClock(clock *SystemClock) error {
	_pointer := _self.ffiObject.incrementPointer("*ObjectStoreMirrorBuilder")
	defer _self.ffiObject.decrementPointer()
	_, _uniffiErr := rustCallWithError[*Error](FfiConverterError{}, func(_uniffiStatus *C.RustCallStatus) bool {
		C.uniffi_slatedb_uniffi_fn_method_objectstoremirrorbuilder_with_system_clock(
			_pointer, FfiConverterSystemClockINSTANCE.Lower(clock), _uniffiStatus)
		return false
	})
	return _uniffiErr.AsError()
}
func (object *ObjectStoreMirrorBuilder) Destroy() {
	runtime.SetFinalizer(object, nil)
	object.ffiObject.destroy()
}

type FfiConverterObjectStoreMirrorBuilder struct{}

var FfiConverterObjectStoreMirrorBuilderINSTANCE = FfiConverterObjectStoreMirrorBuilder{}

func (c FfiConverterObjectStoreMirrorBuilder) Lift(handle C.uint64_t) *ObjectStoreMirrorBuilder {
	result := &ObjectStoreMirrorBuilder{
		newFfiObject(
			handle,
			func(handle C.uint64_t, status *C.RustCallStatus) C.uint64_t {
				return C.uniffi_slatedb_uniffi_fn_clone_objectstoremirrorbuilder(handle, status)
			},
			func(handle C.uint64_t, status *C.RustCallStatus) {
				C.uniffi_slatedb_uniffi_fn_free_objectstoremirrorbuilder(handle, status)
			},
		),
	}
	runtime.SetFinalizer(result, (*ObjectStoreMirrorBuilder).Destroy)
	return result
}

func (c FfiConverterObjectStoreMirrorBuilder) Read(reader io.Reader) *ObjectStoreMirrorBuilder {
	return c.Lift(C.uint64_t(readUint64(reader)))
}

func (c FfiConverterObjectStoreMirrorBuilder) Lower(value *ObjectStoreMirrorBuilder) C.uint64_t {
	// TODO: this is bad - all synchronization from ObjectRuntime.go is discarded here,
	// because the handle will be decremented immediately after this function returns,
	// and someone will be left holding onto a non-locked handle.
	handle := value.ffiObject.incrementPointer("*ObjectStoreMirrorBuilder")
	defer value.ffiObject.decrementPointer()
	return handle
}

func (c FfiConverterObjectStoreMirrorBuilder) Write(writer io.Writer, value *ObjectStoreMirrorBuilder) {
	writeUint64(writer, uint64(c.Lower(value)))
}

func LiftFromExternalObjectStoreMirrorBuilder(handle uint64) *ObjectStoreMirrorBuilder {
	return FfiConverterObjectStoreMirrorBuilderINSTANCE.Lift(C.uint64_t(handle))
}

func LowerToExternalObjectStoreMirrorBuilder(value *ObjectStoreMirrorBuilder) uint64 {
	return uint64(FfiConverterObjectStoreMirrorBuilderINSTANCE.Lower(value))
}

type FfiDestroyerObjectStoreMirrorBuilder struct{}

func (_ FfiDestroyerObjectStoreMirrorBuilder) Destroy(value *ObjectStoreMirrorBuilder) {
	value.Destroy()
}

// Application-provided prefix extractor used to configure prefix-based
// bloom filters and segmented compaction.
type PrefixExtractor interface {
	// Stable identifier for this extractor's configuration. Included in the
	// bloom filter policy name so filters built with different extractors
	// are never mismatched.
	Name() string
	// Returns the prefix length to use for `target`, or `None` when no
	// prefix is extractable.
	PrefixLen(target PrefixTarget) *uint64
}

// Application-provided prefix extractor used to configure prefix-based
// bloom filters and segmented compaction.
type PrefixExtractorImpl struct {
	ffiObject FfiObject
}

// Stable identifier for this extractor's configuration. Included in the
// bloom filter policy name so filters built with different extractors
// are never mismatched.
func (_self *PrefixExtractorImpl) Name() string {
	_pointer := _self.ffiObject.incrementPointer("PrefixExtractor")
	defer _self.ffiObject.decrementPointer()
	return FfiConverterStringINSTANCE.Lift(rustCall(func(_uniffiStatus *C.RustCallStatus) RustBufferI {
		return GoRustBuffer{
			inner: C.uniffi_slatedb_uniffi_fn_method_prefixextractor_name(
				_pointer, _uniffiStatus),
		}
	}))
}

// Returns the prefix length to use for `target`, or `None` when no
// prefix is extractable.
func (_self *PrefixExtractorImpl) PrefixLen(target PrefixTarget) *uint64 {
	_pointer := _self.ffiObject.incrementPointer("PrefixExtractor")
	defer _self.ffiObject.decrementPointer()
	return FfiConverterOptionalUint64INSTANCE.Lift(rustCall(func(_uniffiStatus *C.RustCallStatus) RustBufferI {
		return GoRustBuffer{
			inner: C.uniffi_slatedb_uniffi_fn_method_prefixextractor_prefix_len(
				_pointer, FfiConverterPrefixTargetINSTANCE.Lower(target), _uniffiStatus),
		}
	}))
}
func (object *PrefixExtractorImpl) Destroy() {
	runtime.SetFinalizer(object, nil)
	object.ffiObject.destroy()
}

type FfiConverterPrefixExtractor struct {
	handleMap *concurrentHandleMap[PrefixExtractor]
}

var FfiConverterPrefixExtractorINSTANCE = FfiConverterPrefixExtractor{
	handleMap: newConcurrentHandleMap[PrefixExtractor](),
}

func (c FfiConverterPrefixExtractor) Lift(handle C.uint64_t) PrefixExtractor {
	if uint64(handle)&1 == 0 {
		// Rust-generated handle (even), construct a new object wrapping the handle
		result := &PrefixExtractorImpl{
			newFfiObject(
				handle,
				func(handle C.uint64_t, status *C.RustCallStatus) C.uint64_t {
					return C.uniffi_slatedb_uniffi_fn_clone_prefixextractor(handle, status)
				},
				func(handle C.uint64_t, status *C.RustCallStatus) {
					C.uniffi_slatedb_uniffi_fn_free_prefixextractor(handle, status)
				},
			),
		}
		runtime.SetFinalizer(result, (*PrefixExtractorImpl).Destroy)
		return result
	} else {
		// Go-generated handle (odd), retrieve from the handle map
		val, ok := c.handleMap.tryGet(uint64(handle))
		if !ok {
			panic(fmt.Errorf("no callback in handle map: %d", handle))
		}
		c.handleMap.remove(uint64(handle))
		return val
	}
}

func (c FfiConverterPrefixExtractor) Read(reader io.Reader) PrefixExtractor {
	return c.Lift(C.uint64_t(readUint64(reader)))
}

func (c FfiConverterPrefixExtractor) Lower(value PrefixExtractor) C.uint64_t {
	// TODO: this is bad - all synchronization from ObjectRuntime.go is discarded here,
	// because the handle will be decremented immediately after this function returns,
	// and someone will be left holding onto a non-locked handle.
	if val, ok := value.(*PrefixExtractorImpl); ok {
		// Rust-backed object, clone the handle
		handle := val.ffiObject.incrementPointer("PrefixExtractor")
		defer val.ffiObject.decrementPointer()
		return handle
	} else {
		// Go-backed object, insert into handle map
		return C.uint64_t(c.handleMap.insert(value))
	}
}

func (c FfiConverterPrefixExtractor) Write(writer io.Writer, value PrefixExtractor) {
	writeUint64(writer, uint64(c.Lower(value)))
}

func LiftFromExternalPrefixExtractor(handle uint64) PrefixExtractor {
	return FfiConverterPrefixExtractorINSTANCE.Lift(C.uint64_t(handle))
}

func LowerToExternalPrefixExtractor(value PrefixExtractor) uint64 {
	return uint64(FfiConverterPrefixExtractorINSTANCE.Lower(value))
}

type FfiDestroyerPrefixExtractor struct{}

func (_ FfiDestroyerPrefixExtractor) Destroy(value PrefixExtractor) {
	if val, ok := value.(*PrefixExtractorImpl); ok {
		val.Destroy()
	}
}

//export slatedb_uniffi_filter_policy_cgo_dispatchCallbackInterfacePrefixExtractorMethod0
func slatedb_uniffi_filter_policy_cgo_dispatchCallbackInterfacePrefixExtractorMethod0(uniffiHandle C.uint64_t, uniffiOutReturn *C.RustBuffer, callStatus *C.RustCallStatus) {
	handle := uint64(uniffiHandle)
	uniffiObj, ok := FfiConverterPrefixExtractorINSTANCE.handleMap.tryGet(handle)
	if !ok {
		panic(fmt.Errorf("no callback in handle map: %d", handle))
	}

	res :=
		uniffiObj.Name()

	*uniffiOutReturn = FfiConverterStringINSTANCE.Lower(res)
}

//export slatedb_uniffi_filter_policy_cgo_dispatchCallbackInterfacePrefixExtractorMethod1
func slatedb_uniffi_filter_policy_cgo_dispatchCallbackInterfacePrefixExtractorMethod1(uniffiHandle C.uint64_t, target C.RustBuffer, uniffiOutReturn *C.RustBuffer, callStatus *C.RustCallStatus) {
	handle := uint64(uniffiHandle)
	uniffiObj, ok := FfiConverterPrefixExtractorINSTANCE.handleMap.tryGet(handle)
	if !ok {
		panic(fmt.Errorf("no callback in handle map: %d", handle))
	}

	res :=
		uniffiObj.PrefixLen(
			FfiConverterPrefixTargetINSTANCE.Lift(GoRustBuffer{
				inner: target,
			}),
		)

	*uniffiOutReturn = FfiConverterOptionalUint64INSTANCE.Lower(res)
}

var UniffiVTableCallbackInterfacePrefixExtractorINSTANCE = C.UniffiVTableCallbackInterfacePrefixExtractor{
	uniffiFree:  (C.UniffiCallbackInterfaceFree)(C.slatedb_uniffi_filter_policy_cgo_dispatchCallbackInterfacePrefixExtractorFree),
	uniffiClone: (C.UniffiCallbackInterfaceClone)(C.slatedb_uniffi_filter_policy_cgo_dispatchCallbackInterfacePrefixExtractorClone),
	name:        (C.UniffiCallbackInterfacePrefixExtractorMethod0)(C.slatedb_uniffi_filter_policy_cgo_dispatchCallbackInterfacePrefixExtractorMethod0),
	prefixLen:   (C.UniffiCallbackInterfacePrefixExtractorMethod1)(C.slatedb_uniffi_filter_policy_cgo_dispatchCallbackInterfacePrefixExtractorMethod1),
}

//export slatedb_uniffi_filter_policy_cgo_dispatchCallbackInterfacePrefixExtractorFree
func slatedb_uniffi_filter_policy_cgo_dispatchCallbackInterfacePrefixExtractorFree(handle C.uint64_t) {
	FfiConverterPrefixExtractorINSTANCE.handleMap.remove(uint64(handle))
}

//export slatedb_uniffi_filter_policy_cgo_dispatchCallbackInterfacePrefixExtractorClone
func slatedb_uniffi_filter_policy_cgo_dispatchCallbackInterfacePrefixExtractorClone(handle C.uint64_t) C.uint64_t {
	val, ok := FfiConverterPrefixExtractorINSTANCE.handleMap.tryGet(uint64(handle))
	if !ok {
		panic(fmt.Errorf("no callback in handle map: %d", handle))
	}
	return C.uint64_t(FfiConverterPrefixExtractorINSTANCE.handleMap.insert(val))
}

func (c FfiConverterPrefixExtractor) register() {
	C.uniffi_slatedb_uniffi_fn_init_callback_vtable_prefixextractor(&UniffiVTableCallbackInterfacePrefixExtractorINSTANCE)
}

// Selects the segments whose compacted SSTs a mirror keeps on local disk.
// The database reads the SSTs of all other segments from the wrapped store.
//
// The mirror keeps one answer for each segment and manifest version. It asks
// again when the database writes a new manifest, at a flush or a compaction.
//
// - The empty prefix is the root segment. A database without a segment
// extractor has only the root segment, so `false` for it turns the mirror
// off.
// - A changed answer takes effect at the next manifest. Then the mirror
// downloads the SSTs of a segment that it starts to keep, and removes the
// local copies of a segment that it stops keeping.
// - While those downloads run, reads of the segment can fail with
// `Error::Data`.
// - An error from `should_mirror` counts as `false` for that manifest version.
// The mirror logs a warning.
// - `should_mirror` blocks a runtime thread that all databases share, so it
// must return quickly.
type SegmentFilter interface {
	// Returns true if the mirror keeps the compacted SSTs of the segment with
	// prefix `segment` on local disk.
	ShouldMirror(segment []byte) (bool, error)
}

// Selects the segments whose compacted SSTs a mirror keeps on local disk.
// The database reads the SSTs of all other segments from the wrapped store.
//
// The mirror keeps one answer for each segment and manifest version. It asks
// again when the database writes a new manifest, at a flush or a compaction.
//
// - The empty prefix is the root segment. A database without a segment
// extractor has only the root segment, so `false` for it turns the mirror
// off.
// - A changed answer takes effect at the next manifest. Then the mirror
// downloads the SSTs of a segment that it starts to keep, and removes the
// local copies of a segment that it stops keeping.
// - While those downloads run, reads of the segment can fail with
// `Error::Data`.
// - An error from `should_mirror` counts as `false` for that manifest version.
// The mirror logs a warning.
// - `should_mirror` blocks a runtime thread that all databases share, so it
// must return quickly.
type SegmentFilterImpl struct {
	ffiObject FfiObject
}

// Returns true if the mirror keeps the compacted SSTs of the segment with
// prefix `segment` on local disk.
func (_self *SegmentFilterImpl) ShouldMirror(segment []byte) (bool, error) {
	_pointer := _self.ffiObject.incrementPointer("SegmentFilter")
	defer _self.ffiObject.decrementPointer()
	_uniffiRV, _uniffiErr := rustCallWithError[*SegmentFilterCallbackError](FfiConverterSegmentFilterCallbackError{}, func(_uniffiStatus *C.RustCallStatus) C.int8_t {
		return C.uniffi_slatedb_uniffi_fn_method_segmentfilter_should_mirror(
			_pointer, FfiConverterBytesINSTANCE.Lower(segment), _uniffiStatus)
	})
	if _uniffiErr != nil {
		var _uniffiDefaultValue bool
		return _uniffiDefaultValue, _uniffiErr
	} else {
		return FfiConverterBoolINSTANCE.Lift(_uniffiRV), nil
	}
}
func (object *SegmentFilterImpl) Destroy() {
	runtime.SetFinalizer(object, nil)
	object.ffiObject.destroy()
}

type FfiConverterSegmentFilter struct {
	handleMap *concurrentHandleMap[SegmentFilter]
}

var FfiConverterSegmentFilterINSTANCE = FfiConverterSegmentFilter{
	handleMap: newConcurrentHandleMap[SegmentFilter](),
}

func (c FfiConverterSegmentFilter) Lift(handle C.uint64_t) SegmentFilter {
	if uint64(handle)&1 == 0 {
		// Rust-generated handle (even), construct a new object wrapping the handle
		result := &SegmentFilterImpl{
			newFfiObject(
				handle,
				func(handle C.uint64_t, status *C.RustCallStatus) C.uint64_t {
					return C.uniffi_slatedb_uniffi_fn_clone_segmentfilter(handle, status)
				},
				func(handle C.uint64_t, status *C.RustCallStatus) {
					C.uniffi_slatedb_uniffi_fn_free_segmentfilter(handle, status)
				},
			),
		}
		runtime.SetFinalizer(result, (*SegmentFilterImpl).Destroy)
		return result
	} else {
		// Go-generated handle (odd), retrieve from the handle map
		val, ok := c.handleMap.tryGet(uint64(handle))
		if !ok {
			panic(fmt.Errorf("no callback in handle map: %d", handle))
		}
		c.handleMap.remove(uint64(handle))
		return val
	}
}

func (c FfiConverterSegmentFilter) Read(reader io.Reader) SegmentFilter {
	return c.Lift(C.uint64_t(readUint64(reader)))
}

func (c FfiConverterSegmentFilter) Lower(value SegmentFilter) C.uint64_t {
	// TODO: this is bad - all synchronization from ObjectRuntime.go is discarded here,
	// because the handle will be decremented immediately after this function returns,
	// and someone will be left holding onto a non-locked handle.
	if val, ok := value.(*SegmentFilterImpl); ok {
		// Rust-backed object, clone the handle
		handle := val.ffiObject.incrementPointer("SegmentFilter")
		defer val.ffiObject.decrementPointer()
		return handle
	} else {
		// Go-backed object, insert into handle map
		return C.uint64_t(c.handleMap.insert(value))
	}
}

func (c FfiConverterSegmentFilter) Write(writer io.Writer, value SegmentFilter) {
	writeUint64(writer, uint64(c.Lower(value)))
}

func LiftFromExternalSegmentFilter(handle uint64) SegmentFilter {
	return FfiConverterSegmentFilterINSTANCE.Lift(C.uint64_t(handle))
}

func LowerToExternalSegmentFilter(value SegmentFilter) uint64 {
	return uint64(FfiConverterSegmentFilterINSTANCE.Lower(value))
}

type FfiDestroyerSegmentFilter struct{}

func (_ FfiDestroyerSegmentFilter) Destroy(value SegmentFilter) {
	if val, ok := value.(*SegmentFilterImpl); ok {
		val.Destroy()
	}
}

//export slatedb_uniffi_object_store_mirror_cgo_dispatchCallbackInterfaceSegmentFilterMethod0
func slatedb_uniffi_object_store_mirror_cgo_dispatchCallbackInterfaceSegmentFilterMethod0(uniffiHandle C.uint64_t, segment C.RustBuffer, uniffiOutReturn *C.int8_t, callStatus *C.RustCallStatus) {
	handle := uint64(uniffiHandle)
	uniffiObj, ok := FfiConverterSegmentFilterINSTANCE.handleMap.tryGet(handle)
	if !ok {
		panic(fmt.Errorf("no callback in handle map: %d", handle))
	}

	res, err :=
		uniffiObj.ShouldMirror(
			FfiConverterBytesINSTANCE.Lift(GoRustBuffer{
				inner: segment,
			}),
		)

	if err != nil {
		var actualError *SegmentFilterCallbackError
		if errors.As(err, &actualError) {
			*callStatus = C.RustCallStatus{
				code:     C.int8_t(uniffiCallbackResultError),
				errorBuf: FfiConverterSegmentFilterCallbackErrorINSTANCE.Lower(actualError),
			}
		} else {
			*callStatus = C.RustCallStatus{
				code: C.int8_t(uniffiCallbackUnexpectedResultError),
			}
		}
		return
	}

	*uniffiOutReturn = FfiConverterBoolINSTANCE.Lower(res)
}

var UniffiVTableCallbackInterfaceSegmentFilterINSTANCE = C.UniffiVTableCallbackInterfaceSegmentFilter{
	uniffiFree:   (C.UniffiCallbackInterfaceFree)(C.slatedb_uniffi_object_store_mirror_cgo_dispatchCallbackInterfaceSegmentFilterFree),
	uniffiClone:  (C.UniffiCallbackInterfaceClone)(C.slatedb_uniffi_object_store_mirror_cgo_dispatchCallbackInterfaceSegmentFilterClone),
	shouldMirror: (C.UniffiCallbackInterfaceSegmentFilterMethod0)(C.slatedb_uniffi_object_store_mirror_cgo_dispatchCallbackInterfaceSegmentFilterMethod0),
}

//export slatedb_uniffi_object_store_mirror_cgo_dispatchCallbackInterfaceSegmentFilterFree
func slatedb_uniffi_object_store_mirror_cgo_dispatchCallbackInterfaceSegmentFilterFree(handle C.uint64_t) {
	FfiConverterSegmentFilterINSTANCE.handleMap.remove(uint64(handle))
}

//export slatedb_uniffi_object_store_mirror_cgo_dispatchCallbackInterfaceSegmentFilterClone
func slatedb_uniffi_object_store_mirror_cgo_dispatchCallbackInterfaceSegmentFilterClone(handle C.uint64_t) C.uint64_t {
	val, ok := FfiConverterSegmentFilterINSTANCE.handleMap.tryGet(uint64(handle))
	if !ok {
		panic(fmt.Errorf("no callback in handle map: %d", handle))
	}
	return C.uint64_t(FfiConverterSegmentFilterINSTANCE.handleMap.insert(val))
}

func (c FfiConverterSegmentFilter) register() {
	C.uniffi_slatedb_uniffi_fn_init_callback_vtable_segmentfilter(&UniffiVTableCallbackInterfaceSegmentFilterINSTANCE)
}

// Mutable database settings object used to configure a [`crate::DbBuilder`].
type SettingsInterface interface {
	// Sets a settings field by dotted path using a JSON literal value.
	//
	// `key` identifies the field to update. Use `.` to address nested objects,
	// for example `compactor_options.max_sst_size`.
	//
	// `value_json` must be a valid JSON literal matching the target field's
	// expected type. That means strings must be quoted JSON strings, numbers
	// should be passed as JSON numbers, booleans as `true`/`false`, and
	// optional fields can be cleared with `null`.
	//
	// Missing or `null` intermediate objects in the dotted path are created
	// automatically. If the update would produce an invalid `slatedb::Settings`
	// value, the method returns an error and leaves the current settings
	// unchanged.
	//
	// Examples:
	//
	// - `set("flush_interval", "\"250ms\"")`
	// - `set("default_ttl_millis", "42")`
	// - `set("default_ttl_millis", "null")`
	// - `set("compactor_options.max_sst_size", "33554432")`
	Set(key string, valueJson string) error
	// Serializes the current settings value to a JSON string.
	ToJsonString() (string, error)
}

// Mutable database settings object used to configure a [`crate::DbBuilder`].
type Settings struct {
	ffiObject FfiObject
}

// Creates a settings object populated with SlateDB defaults.
func SettingsDefault() *Settings {
	return FfiConverterSettingsINSTANCE.Lift(rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint64_t {
		return C.uniffi_slatedb_uniffi_fn_constructor_settings_default(_uniffiStatus)
	}))
}

// Loads settings from environment variables using `prefix`.
func SettingsFromEnv(prefix string) (*Settings, error) {
	_uniffiRV, _uniffiErr := rustCallWithError[*Error](FfiConverterError{}, func(_uniffiStatus *C.RustCallStatus) C.uint64_t {
		return C.uniffi_slatedb_uniffi_fn_constructor_settings_from_env(FfiConverterStringINSTANCE.Lower(prefix), _uniffiStatus)
	})
	if _uniffiErr != nil {
		var _uniffiDefaultValue *Settings
		return _uniffiDefaultValue, _uniffiErr
	} else {
		return FfiConverterSettingsINSTANCE.Lift(_uniffiRV), nil
	}
}

// Loads settings from environment variables, falling back to `default_settings`.
func SettingsFromEnvWithDefault(prefix string, defaultSettings *Settings) (*Settings, error) {
	_uniffiRV, _uniffiErr := rustCallWithError[*Error](FfiConverterError{}, func(_uniffiStatus *C.RustCallStatus) C.uint64_t {
		return C.uniffi_slatedb_uniffi_fn_constructor_settings_from_env_with_default(FfiConverterStringINSTANCE.Lower(prefix), FfiConverterSettingsINSTANCE.Lower(defaultSettings), _uniffiStatus)
	})
	if _uniffiErr != nil {
		var _uniffiDefaultValue *Settings
		return _uniffiDefaultValue, _uniffiErr
	} else {
		return FfiConverterSettingsINSTANCE.Lift(_uniffiRV), nil
	}
}

// Loads settings from a JSON, TOML, or YAML file based on its extension.
func SettingsFromFile(path string) (*Settings, error) {
	_uniffiRV, _uniffiErr := rustCallWithError[*Error](FfiConverterError{}, func(_uniffiStatus *C.RustCallStatus) C.uint64_t {
		return C.uniffi_slatedb_uniffi_fn_constructor_settings_from_file(FfiConverterStringINSTANCE.Lower(path), _uniffiStatus)
	})
	if _uniffiErr != nil {
		var _uniffiDefaultValue *Settings
		return _uniffiDefaultValue, _uniffiErr
	} else {
		return FfiConverterSettingsINSTANCE.Lift(_uniffiRV), nil
	}
}

// Parses settings from a JSON string.
func SettingsFromJsonString(json string) (*Settings, error) {
	_uniffiRV, _uniffiErr := rustCallWithError[*Error](FfiConverterError{}, func(_uniffiStatus *C.RustCallStatus) C.uint64_t {
		return C.uniffi_slatedb_uniffi_fn_constructor_settings_from_json_string(FfiConverterStringINSTANCE.Lower(json), _uniffiStatus)
	})
	if _uniffiErr != nil {
		var _uniffiDefaultValue *Settings
		return _uniffiDefaultValue, _uniffiErr
	} else {
		return FfiConverterSettingsINSTANCE.Lift(_uniffiRV), nil
	}
}

// Loads settings from SlateDB's default file and environment lookup order.
func SettingsLoad() (*Settings, error) {
	_uniffiRV, _uniffiErr := rustCallWithError[*Error](FfiConverterError{}, func(_uniffiStatus *C.RustCallStatus) C.uint64_t {
		return C.uniffi_slatedb_uniffi_fn_constructor_settings_load(_uniffiStatus)
	})
	if _uniffiErr != nil {
		var _uniffiDefaultValue *Settings
		return _uniffiDefaultValue, _uniffiErr
	} else {
		return FfiConverterSettingsINSTANCE.Lift(_uniffiRV), nil
	}
}

// Sets a settings field by dotted path using a JSON literal value.
//
// `key` identifies the field to update. Use `.` to address nested objects,
// for example `compactor_options.max_sst_size`.
//
// `value_json` must be a valid JSON literal matching the target field's
// expected type. That means strings must be quoted JSON strings, numbers
// should be passed as JSON numbers, booleans as `true`/`false`, and
// optional fields can be cleared with `null`.
//
// Missing or `null` intermediate objects in the dotted path are created
// automatically. If the update would produce an invalid `slatedb::Settings`
// value, the method returns an error and leaves the current settings
// unchanged.
//
// Examples:
//
// - `set("flush_interval", "\"250ms\"")`
// - `set("default_ttl_millis", "42")`
// - `set("default_ttl_millis", "null")`
// - `set("compactor_options.max_sst_size", "33554432")`
func (_self *Settings) Set(key string, valueJson string) error {
	_pointer := _self.ffiObject.incrementPointer("*Settings")
	defer _self.ffiObject.decrementPointer()
	_, _uniffiErr := rustCallWithError[*Error](FfiConverterError{}, func(_uniffiStatus *C.RustCallStatus) bool {
		C.uniffi_slatedb_uniffi_fn_method_settings_set(
			_pointer, FfiConverterStringINSTANCE.Lower(key), FfiConverterStringINSTANCE.Lower(valueJson), _uniffiStatus)
		return false
	})
	return _uniffiErr.AsError()
}

// Serializes the current settings value to a JSON string.
func (_self *Settings) ToJsonString() (string, error) {
	_pointer := _self.ffiObject.incrementPointer("*Settings")
	defer _self.ffiObject.decrementPointer()
	_uniffiRV, _uniffiErr := rustCallWithError[*Error](FfiConverterError{}, func(_uniffiStatus *C.RustCallStatus) RustBufferI {
		return GoRustBuffer{
			inner: C.uniffi_slatedb_uniffi_fn_method_settings_to_json_string(
				_pointer, _uniffiStatus),
		}
	})
	if _uniffiErr != nil {
		var _uniffiDefaultValue string
		return _uniffiDefaultValue, _uniffiErr
	} else {
		return FfiConverterStringINSTANCE.Lift(_uniffiRV), nil
	}
}
func (object *Settings) Destroy() {
	runtime.SetFinalizer(object, nil)
	object.ffiObject.destroy()
}

type FfiConverterSettings struct{}

var FfiConverterSettingsINSTANCE = FfiConverterSettings{}

func (c FfiConverterSettings) Lift(handle C.uint64_t) *Settings {
	result := &Settings{
		newFfiObject(
			handle,
			func(handle C.uint64_t, status *C.RustCallStatus) C.uint64_t {
				return C.uniffi_slatedb_uniffi_fn_clone_settings(handle, status)
			},
			func(handle C.uint64_t, status *C.RustCallStatus) {
				C.uniffi_slatedb_uniffi_fn_free_settings(handle, status)
			},
		),
	}
	runtime.SetFinalizer(result, (*Settings).Destroy)
	return result
}

func (c FfiConverterSettings) Read(reader io.Reader) *Settings {
	return c.Lift(C.uint64_t(readUint64(reader)))
}

func (c FfiConverterSettings) Lower(value *Settings) C.uint64_t {
	// TODO: this is bad - all synchronization from ObjectRuntime.go is discarded here,
	// because the handle will be decremented immediately after this function returns,
	// and someone will be left holding onto a non-locked handle.
	handle := value.ffiObject.incrementPointer("*Settings")
	defer value.ffiObject.decrementPointer()
	return handle
}

func (c FfiConverterSettings) Write(writer io.Writer, value *Settings) {
	writeUint64(writer, uint64(c.Lower(value)))
}

func LiftFromExternalSettings(handle uint64) *Settings {
	return FfiConverterSettingsINSTANCE.Lift(C.uint64_t(handle))
}

func LowerToExternalSettings(value *Settings) uint64 {
	return uint64(FfiConverterSettingsINSTANCE.Lower(value))
}

type FfiDestroyerSettings struct{}

func (_ FfiDestroyerSettings) Destroy(value *Settings) {
	value.Destroy()
}

// Live iterator over SlateDB WAL files starting at a required WAL file ID.
type SlateDbWalIteratorInterface interface {
	// Returns rows from the next fully consumed WAL file. When it reaches the
	// current tail, this call waits for the next WAL file rather than ending.
	Next() (*WalRows, error)
}

// Live iterator over SlateDB WAL files starting at a required WAL file ID.
type SlateDbWalIterator struct {
	ffiObject FfiObject
}

// Returns rows from the next fully consumed WAL file. When it reaches the
// current tail, this call waits for the next WAL file rather than ending.
func (_self *SlateDbWalIterator) Next() (*WalRows, error) {
	_pointer := _self.ffiObject.incrementPointer("*SlateDbWalIterator")
	defer _self.ffiObject.decrementPointer()
	res, err := uniffiRustCallAsync[*Error](
		FfiConverterErrorINSTANCE,
		// completeFn
		func(handle C.uint64_t, status *C.RustCallStatus) RustBufferI {
			res := C.ffi_slatedb_uniffi_rust_future_complete_rust_buffer(handle, status)
			return GoRustBuffer{
				inner: res,
			}
		},
		// liftFn
		func(ffi RustBufferI) *WalRows {
			return FfiConverterOptionalWalRowsINSTANCE.Lift(ffi)
		},
		C.uniffi_slatedb_uniffi_fn_method_slatedbwaliterator_next(
			_pointer),
		// pollFn
		func(handle C.uint64_t, continuation C.UniffiRustFutureContinuationCallback, data C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_poll_rust_buffer(handle, continuation, data)
		},
		// freeFn
		func(handle C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_free_rust_buffer(handle)
		},
	)

	if err == nil {
		return res, nil
	}

	return res, err
}
func (object *SlateDbWalIterator) Destroy() {
	runtime.SetFinalizer(object, nil)
	object.ffiObject.destroy()
}

type FfiConverterSlateDbWalIterator struct{}

var FfiConverterSlateDbWalIteratorINSTANCE = FfiConverterSlateDbWalIterator{}

func (c FfiConverterSlateDbWalIterator) Lift(handle C.uint64_t) *SlateDbWalIterator {
	result := &SlateDbWalIterator{
		newFfiObject(
			handle,
			func(handle C.uint64_t, status *C.RustCallStatus) C.uint64_t {
				return C.uniffi_slatedb_uniffi_fn_clone_slatedbwaliterator(handle, status)
			},
			func(handle C.uint64_t, status *C.RustCallStatus) {
				C.uniffi_slatedb_uniffi_fn_free_slatedbwaliterator(handle, status)
			},
		),
	}
	runtime.SetFinalizer(result, (*SlateDbWalIterator).Destroy)
	return result
}

func (c FfiConverterSlateDbWalIterator) Read(reader io.Reader) *SlateDbWalIterator {
	return c.Lift(C.uint64_t(readUint64(reader)))
}

func (c FfiConverterSlateDbWalIterator) Lower(value *SlateDbWalIterator) C.uint64_t {
	// TODO: this is bad - all synchronization from ObjectRuntime.go is discarded here,
	// because the handle will be decremented immediately after this function returns,
	// and someone will be left holding onto a non-locked handle.
	handle := value.ffiObject.incrementPointer("*SlateDbWalIterator")
	defer value.ffiObject.decrementPointer()
	return handle
}

func (c FfiConverterSlateDbWalIterator) Write(writer io.Writer, value *SlateDbWalIterator) {
	writeUint64(writer, uint64(c.Lower(value)))
}

func LiftFromExternalSlateDbWalIterator(handle uint64) *SlateDbWalIterator {
	return FfiConverterSlateDbWalIteratorINSTANCE.Lift(C.uint64_t(handle))
}

func LowerToExternalSlateDbWalIterator(value *SlateDbWalIterator) uint64 {
	return uint64(FfiConverterSlateDbWalIteratorINSTANCE.Lower(value))
}

type FfiDestroyerSlateDbWalIterator struct{}

func (_ FfiDestroyerSlateDbWalIterator) Destroy(value *SlateDbWalIterator) {
	value.Destroy()
}

// CDC reader backed by SlateDB's native live WAL reader.
type SlateDbWalReaderInterface interface {
	// Opens a live iterator starting at start_wal_file_id. The iterator waits
	// and polls internally when it reaches the current WAL tail.
	Iterator(startWalFileId uint64) (*SlateDbWalIterator, error)
	// Returns a snapshot of the current WAL tail after replay_after_wal_id, or
	// the supplied ID when no later WAL file exists.
	LastWalFileId(replayAfterWalId uint64) (uint64, error)
}

// CDC reader backed by SlateDB's native live WAL reader.
type SlateDbWalReader struct {
	ffiObject FfiObject
}

// Opens a reader when the manifest and WAL use the same object store.
func NewSlateDbWalReader(path string, objectStore *ObjectStore) (*SlateDbWalReader, error) {
	_uniffiRV, _uniffiErr := rustCallWithError[*Error](FfiConverterError{}, func(_uniffiStatus *C.RustCallStatus) C.uint64_t {
		return C.uniffi_slatedb_uniffi_fn_constructor_slatedbwalreader_new(FfiConverterStringINSTANCE.Lower(path), FfiConverterObjectStoreINSTANCE.Lower(objectStore), _uniffiStatus)
	})
	if _uniffiErr != nil {
		var _uniffiDefaultValue *SlateDbWalReader
		return _uniffiDefaultValue, _uniffiErr
	} else {
		return FfiConverterSlateDbWalReaderINSTANCE.Lift(_uniffiRV), nil
	}
}

// Opens a reader with explicit fetch options.
func SlateDbWalReaderWithOptions(path string, objectStore *ObjectStore, options SlateDbWalReaderOptions) (*SlateDbWalReader, error) {
	_uniffiRV, _uniffiErr := rustCallWithError[*Error](FfiConverterError{}, func(_uniffiStatus *C.RustCallStatus) C.uint64_t {
		return C.uniffi_slatedb_uniffi_fn_constructor_slatedbwalreader_with_options(FfiConverterStringINSTANCE.Lower(path), FfiConverterObjectStoreINSTANCE.Lower(objectStore), FfiConverterSlateDbWalReaderOptionsINSTANCE.Lower(options), _uniffiStatus)
	})
	if _uniffiErr != nil {
		var _uniffiDefaultValue *SlateDbWalReader
		return _uniffiDefaultValue, _uniffiErr
	} else {
		return FfiConverterSlateDbWalReaderINSTANCE.Lift(_uniffiRV), nil
	}
}

// Opens a reader for a database with a dedicated WAL object store.
func SlateDbWalReaderWithWalObjectStore(path string, objectStore *ObjectStore, walObjectStore *ObjectStore) (*SlateDbWalReader, error) {
	_uniffiRV, _uniffiErr := rustCallWithError[*Error](FfiConverterError{}, func(_uniffiStatus *C.RustCallStatus) C.uint64_t {
		return C.uniffi_slatedb_uniffi_fn_constructor_slatedbwalreader_with_wal_object_store(FfiConverterStringINSTANCE.Lower(path), FfiConverterObjectStoreINSTANCE.Lower(objectStore), FfiConverterObjectStoreINSTANCE.Lower(walObjectStore), _uniffiStatus)
	})
	if _uniffiErr != nil {
		var _uniffiDefaultValue *SlateDbWalReader
		return _uniffiDefaultValue, _uniffiErr
	} else {
		return FfiConverterSlateDbWalReaderINSTANCE.Lift(_uniffiRV), nil
	}
}

// Opens a reader for a dedicated WAL object store with explicit options.
func SlateDbWalReaderWithWalObjectStoreAndOptions(path string, objectStore *ObjectStore, walObjectStore *ObjectStore, options SlateDbWalReaderOptions) (*SlateDbWalReader, error) {
	_uniffiRV, _uniffiErr := rustCallWithError[*Error](FfiConverterError{}, func(_uniffiStatus *C.RustCallStatus) C.uint64_t {
		return C.uniffi_slatedb_uniffi_fn_constructor_slatedbwalreader_with_wal_object_store_and_options(FfiConverterStringINSTANCE.Lower(path), FfiConverterObjectStoreINSTANCE.Lower(objectStore), FfiConverterObjectStoreINSTANCE.Lower(walObjectStore), FfiConverterSlateDbWalReaderOptionsINSTANCE.Lower(options), _uniffiStatus)
	})
	if _uniffiErr != nil {
		var _uniffiDefaultValue *SlateDbWalReader
		return _uniffiDefaultValue, _uniffiErr
	} else {
		return FfiConverterSlateDbWalReaderINSTANCE.Lift(_uniffiRV), nil
	}
}

// Opens a live iterator starting at start_wal_file_id. The iterator waits
// and polls internally when it reaches the current WAL tail.
func (_self *SlateDbWalReader) Iterator(startWalFileId uint64) (*SlateDbWalIterator, error) {
	_pointer := _self.ffiObject.incrementPointer("*SlateDbWalReader")
	defer _self.ffiObject.decrementPointer()
	res, err := uniffiRustCallAsync[*Error](
		FfiConverterErrorINSTANCE,
		// completeFn
		func(handle C.uint64_t, status *C.RustCallStatus) C.uint64_t {
			res := C.ffi_slatedb_uniffi_rust_future_complete_u64(handle, status)
			return res
		},
		// liftFn
		func(ffi C.uint64_t) *SlateDbWalIterator {
			return FfiConverterSlateDbWalIteratorINSTANCE.Lift(ffi)
		},
		C.uniffi_slatedb_uniffi_fn_method_slatedbwalreader_iterator(
			_pointer, FfiConverterUint64INSTANCE.Lower(startWalFileId)),
		// pollFn
		func(handle C.uint64_t, continuation C.UniffiRustFutureContinuationCallback, data C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_poll_u64(handle, continuation, data)
		},
		// freeFn
		func(handle C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_free_u64(handle)
		},
	)

	if err == nil {
		return res, nil
	}

	return res, err
}

// Returns a snapshot of the current WAL tail after replay_after_wal_id, or
// the supplied ID when no later WAL file exists.
func (_self *SlateDbWalReader) LastWalFileId(replayAfterWalId uint64) (uint64, error) {
	_pointer := _self.ffiObject.incrementPointer("*SlateDbWalReader")
	defer _self.ffiObject.decrementPointer()
	res, err := uniffiRustCallAsync[*Error](
		FfiConverterErrorINSTANCE,
		// completeFn
		func(handle C.uint64_t, status *C.RustCallStatus) C.uint64_t {
			res := C.ffi_slatedb_uniffi_rust_future_complete_u64(handle, status)
			return res
		},
		// liftFn
		func(ffi C.uint64_t) uint64 {
			return FfiConverterUint64INSTANCE.Lift(ffi)
		},
		C.uniffi_slatedb_uniffi_fn_method_slatedbwalreader_last_wal_file_id(
			_pointer, FfiConverterUint64INSTANCE.Lower(replayAfterWalId)),
		// pollFn
		func(handle C.uint64_t, continuation C.UniffiRustFutureContinuationCallback, data C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_poll_u64(handle, continuation, data)
		},
		// freeFn
		func(handle C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_free_u64(handle)
		},
	)

	if err == nil {
		return res, nil
	}

	return res, err
}
func (object *SlateDbWalReader) Destroy() {
	runtime.SetFinalizer(object, nil)
	object.ffiObject.destroy()
}

type FfiConverterSlateDbWalReader struct{}

var FfiConverterSlateDbWalReaderINSTANCE = FfiConverterSlateDbWalReader{}

func (c FfiConverterSlateDbWalReader) Lift(handle C.uint64_t) *SlateDbWalReader {
	result := &SlateDbWalReader{
		newFfiObject(
			handle,
			func(handle C.uint64_t, status *C.RustCallStatus) C.uint64_t {
				return C.uniffi_slatedb_uniffi_fn_clone_slatedbwalreader(handle, status)
			},
			func(handle C.uint64_t, status *C.RustCallStatus) {
				C.uniffi_slatedb_uniffi_fn_free_slatedbwalreader(handle, status)
			},
		),
	}
	runtime.SetFinalizer(result, (*SlateDbWalReader).Destroy)
	return result
}

func (c FfiConverterSlateDbWalReader) Read(reader io.Reader) *SlateDbWalReader {
	return c.Lift(C.uint64_t(readUint64(reader)))
}

func (c FfiConverterSlateDbWalReader) Lower(value *SlateDbWalReader) C.uint64_t {
	// TODO: this is bad - all synchronization from ObjectRuntime.go is discarded here,
	// because the handle will be decremented immediately after this function returns,
	// and someone will be left holding onto a non-locked handle.
	handle := value.ffiObject.incrementPointer("*SlateDbWalReader")
	defer value.ffiObject.decrementPointer()
	return handle
}

func (c FfiConverterSlateDbWalReader) Write(writer io.Writer, value *SlateDbWalReader) {
	writeUint64(writer, uint64(c.Lower(value)))
}

func LiftFromExternalSlateDbWalReader(handle uint64) *SlateDbWalReader {
	return FfiConverterSlateDbWalReaderINSTANCE.Lift(C.uint64_t(handle))
}

func LowerToExternalSlateDbWalReader(value *SlateDbWalReader) uint64 {
	return uint64(FfiConverterSlateDbWalReaderINSTANCE.Lower(value))
}

type FfiDestroyerSlateDbWalReader struct{}

func (_ FfiDestroyerSlateDbWalReader) Destroy(value *SlateDbWalReader) {
	value.Destroy()
}

// The clock a `Db`, `DbReader` or `Admin` reads wall time from. Every engine
// timer follows it: TTL expiry, checkpoint lifetimes, flush and poll ticks,
// the object-store retry backoff and the flush timeout.
type SystemClockInterface interface {
	// Moves a mock clock forward by `millis`. Engine tasks sleeping on the
	// clock see the new time when the runtime next polls them; `advance`
	// returns without waiting for that, so a test must wait for the effect it
	// expects (an expired key, a completed flush) rather than assert it at
	// once. Refused on the default clock and when the result is not a
	// representable timestamp.
	Advance(millis uint64) error
	IsMock() bool
	// The clock's current time in milliseconds since the Unix epoch.
	NowMillis() int64
	// Sets a mock clock to `ts_millis`. The engine's tickers require a
	// monotonic clock, so a time before the clock's current one is refused,
	// as is one that is not a representable timestamp. Refused on the default
	// clock.
	Set(tsMillis int64) error
}

// The clock a `Db`, `DbReader` or `Admin` reads wall time from. Every engine
// timer follows it: TTL expiry, checkpoint lifetimes, flush and poll ticks,
// the object-store retry backoff and the flush timeout.
type SystemClock struct {
	ffiObject FfiObject
}

// The process clock.
func SystemClockDefaultClock() *SystemClock {
	return FfiConverterSystemClockINSTANCE.Lift(rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint64_t {
		return C.uniffi_slatedb_uniffi_fn_constructor_systemclock_default_clock(_uniffiStatus)
	}))
}

// A clock frozen at `initial_ts_millis` (milliseconds since the Unix
// epoch) that moves only through `advance` and `set`. Refused when
// `initial_ts_millis` is not a representable timestamp.
func SystemClockMock(initialTsMillis int64) (*SystemClock, error) {
	_uniffiRV, _uniffiErr := rustCallWithError[*Error](FfiConverterError{}, func(_uniffiStatus *C.RustCallStatus) C.uint64_t {
		return C.uniffi_slatedb_uniffi_fn_constructor_systemclock_mock(FfiConverterInt64INSTANCE.Lower(initialTsMillis), _uniffiStatus)
	})
	if _uniffiErr != nil {
		var _uniffiDefaultValue *SystemClock
		return _uniffiDefaultValue, _uniffiErr
	} else {
		return FfiConverterSystemClockINSTANCE.Lift(_uniffiRV), nil
	}
}

// Moves a mock clock forward by `millis`. Engine tasks sleeping on the
// clock see the new time when the runtime next polls them; `advance`
// returns without waiting for that, so a test must wait for the effect it
// expects (an expired key, a completed flush) rather than assert it at
// once. Refused on the default clock and when the result is not a
// representable timestamp.
func (_self *SystemClock) Advance(millis uint64) error {
	_pointer := _self.ffiObject.incrementPointer("*SystemClock")
	defer _self.ffiObject.decrementPointer()
	_, err := uniffiRustCallAsync[*Error](
		FfiConverterErrorINSTANCE,
		// completeFn
		func(handle C.uint64_t, status *C.RustCallStatus) struct{} {
			C.ffi_slatedb_uniffi_rust_future_complete_void(handle, status)
			return struct{}{}
		},
		// liftFn
		func(_ struct{}) struct{} { return struct{}{} },
		C.uniffi_slatedb_uniffi_fn_method_systemclock_advance(
			_pointer, FfiConverterUint64INSTANCE.Lower(millis)),
		// pollFn
		func(handle C.uint64_t, continuation C.UniffiRustFutureContinuationCallback, data C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_poll_void(handle, continuation, data)
		},
		// freeFn
		func(handle C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_free_void(handle)
		},
	)

	if err == nil {
		return nil
	}

	return err
}

func (_self *SystemClock) IsMock() bool {
	_pointer := _self.ffiObject.incrementPointer("*SystemClock")
	defer _self.ffiObject.decrementPointer()
	return FfiConverterBoolINSTANCE.Lift(rustCall(func(_uniffiStatus *C.RustCallStatus) C.int8_t {
		return C.uniffi_slatedb_uniffi_fn_method_systemclock_is_mock(
			_pointer, _uniffiStatus)
	}))
}

// The clock's current time in milliseconds since the Unix epoch.
func (_self *SystemClock) NowMillis() int64 {
	_pointer := _self.ffiObject.incrementPointer("*SystemClock")
	defer _self.ffiObject.decrementPointer()
	return FfiConverterInt64INSTANCE.Lift(rustCall(func(_uniffiStatus *C.RustCallStatus) C.int64_t {
		return C.uniffi_slatedb_uniffi_fn_method_systemclock_now_millis(
			_pointer, _uniffiStatus)
	}))
}

// Sets a mock clock to `ts_millis`. The engine's tickers require a
// monotonic clock, so a time before the clock's current one is refused,
// as is one that is not a representable timestamp. Refused on the default
// clock.
func (_self *SystemClock) Set(tsMillis int64) error {
	_pointer := _self.ffiObject.incrementPointer("*SystemClock")
	defer _self.ffiObject.decrementPointer()
	_, _uniffiErr := rustCallWithError[*Error](FfiConverterError{}, func(_uniffiStatus *C.RustCallStatus) bool {
		C.uniffi_slatedb_uniffi_fn_method_systemclock_set(
			_pointer, FfiConverterInt64INSTANCE.Lower(tsMillis), _uniffiStatus)
		return false
	})
	return _uniffiErr.AsError()
}
func (object *SystemClock) Destroy() {
	runtime.SetFinalizer(object, nil)
	object.ffiObject.destroy()
}

type FfiConverterSystemClock struct{}

var FfiConverterSystemClockINSTANCE = FfiConverterSystemClock{}

func (c FfiConverterSystemClock) Lift(handle C.uint64_t) *SystemClock {
	result := &SystemClock{
		newFfiObject(
			handle,
			func(handle C.uint64_t, status *C.RustCallStatus) C.uint64_t {
				return C.uniffi_slatedb_uniffi_fn_clone_systemclock(handle, status)
			},
			func(handle C.uint64_t, status *C.RustCallStatus) {
				C.uniffi_slatedb_uniffi_fn_free_systemclock(handle, status)
			},
		),
	}
	runtime.SetFinalizer(result, (*SystemClock).Destroy)
	return result
}

func (c FfiConverterSystemClock) Read(reader io.Reader) *SystemClock {
	return c.Lift(C.uint64_t(readUint64(reader)))
}

func (c FfiConverterSystemClock) Lower(value *SystemClock) C.uint64_t {
	// TODO: this is bad - all synchronization from ObjectRuntime.go is discarded here,
	// because the handle will be decremented immediately after this function returns,
	// and someone will be left holding onto a non-locked handle.
	handle := value.ffiObject.incrementPointer("*SystemClock")
	defer value.ffiObject.decrementPointer()
	return handle
}

func (c FfiConverterSystemClock) Write(writer io.Writer, value *SystemClock) {
	writeUint64(writer, uint64(c.Lower(value)))
}

func LiftFromExternalSystemClock(handle uint64) *SystemClock {
	return FfiConverterSystemClockINSTANCE.Lift(C.uint64_t(handle))
}

func LowerToExternalSystemClock(value *SystemClock) uint64 {
	return uint64(FfiConverterSystemClockINSTANCE.Lower(value))
}

type FfiDestroyerSystemClock struct{}

func (_ FfiDestroyerSystemClock) Destroy(value *SystemClock) {
	value.Destroy()
}

// Handle for an up/down counter metric.
type UpDownCounter interface {
	// Adds `value` to the counter.
	Increment(value int64)
}

// Handle for an up/down counter metric.
type UpDownCounterImpl struct {
	ffiObject FfiObject
}

// Adds `value` to the counter.
func (_self *UpDownCounterImpl) Increment(value int64) {
	_pointer := _self.ffiObject.incrementPointer("UpDownCounter")
	defer _self.ffiObject.decrementPointer()
	rustCall(func(_uniffiStatus *C.RustCallStatus) bool {
		C.uniffi_slatedb_uniffi_fn_method_updowncounter_increment(
			_pointer, FfiConverterInt64INSTANCE.Lower(value), _uniffiStatus)
		return false
	})
}
func (object *UpDownCounterImpl) Destroy() {
	runtime.SetFinalizer(object, nil)
	object.ffiObject.destroy()
}

type FfiConverterUpDownCounter struct {
	handleMap *concurrentHandleMap[UpDownCounter]
}

var FfiConverterUpDownCounterINSTANCE = FfiConverterUpDownCounter{
	handleMap: newConcurrentHandleMap[UpDownCounter](),
}

func (c FfiConverterUpDownCounter) Lift(handle C.uint64_t) UpDownCounter {
	if uint64(handle)&1 == 0 {
		// Rust-generated handle (even), construct a new object wrapping the handle
		result := &UpDownCounterImpl{
			newFfiObject(
				handle,
				func(handle C.uint64_t, status *C.RustCallStatus) C.uint64_t {
					return C.uniffi_slatedb_uniffi_fn_clone_updowncounter(handle, status)
				},
				func(handle C.uint64_t, status *C.RustCallStatus) {
					C.uniffi_slatedb_uniffi_fn_free_updowncounter(handle, status)
				},
			),
		}
		runtime.SetFinalizer(result, (*UpDownCounterImpl).Destroy)
		return result
	} else {
		// Go-generated handle (odd), retrieve from the handle map
		val, ok := c.handleMap.tryGet(uint64(handle))
		if !ok {
			panic(fmt.Errorf("no callback in handle map: %d", handle))
		}
		c.handleMap.remove(uint64(handle))
		return val
	}
}

func (c FfiConverterUpDownCounter) Read(reader io.Reader) UpDownCounter {
	return c.Lift(C.uint64_t(readUint64(reader)))
}

func (c FfiConverterUpDownCounter) Lower(value UpDownCounter) C.uint64_t {
	// TODO: this is bad - all synchronization from ObjectRuntime.go is discarded here,
	// because the handle will be decremented immediately after this function returns,
	// and someone will be left holding onto a non-locked handle.
	if val, ok := value.(*UpDownCounterImpl); ok {
		// Rust-backed object, clone the handle
		handle := val.ffiObject.incrementPointer("UpDownCounter")
		defer val.ffiObject.decrementPointer()
		return handle
	} else {
		// Go-backed object, insert into handle map
		return C.uint64_t(c.handleMap.insert(value))
	}
}

func (c FfiConverterUpDownCounter) Write(writer io.Writer, value UpDownCounter) {
	writeUint64(writer, uint64(c.Lower(value)))
}

func LiftFromExternalUpDownCounter(handle uint64) UpDownCounter {
	return FfiConverterUpDownCounterINSTANCE.Lift(C.uint64_t(handle))
}

func LowerToExternalUpDownCounter(value UpDownCounter) uint64 {
	return uint64(FfiConverterUpDownCounterINSTANCE.Lower(value))
}

type FfiDestroyerUpDownCounter struct{}

func (_ FfiDestroyerUpDownCounter) Destroy(value UpDownCounter) {
	if val, ok := value.(*UpDownCounterImpl); ok {
		val.Destroy()
	}
}

//export slatedb_uniffi_metrics_cgo_dispatchCallbackInterfaceUpDownCounterMethod0
func slatedb_uniffi_metrics_cgo_dispatchCallbackInterfaceUpDownCounterMethod0(uniffiHandle C.uint64_t, value C.int64_t, uniffiOutReturn *C.void, callStatus *C.RustCallStatus) {
	handle := uint64(uniffiHandle)
	uniffiObj, ok := FfiConverterUpDownCounterINSTANCE.handleMap.tryGet(handle)
	if !ok {
		panic(fmt.Errorf("no callback in handle map: %d", handle))
	}

	uniffiObj.Increment(
		FfiConverterInt64INSTANCE.Lift(value),
	)

}

var UniffiVTableCallbackInterfaceUpDownCounterINSTANCE = C.UniffiVTableCallbackInterfaceUpDownCounter{
	uniffiFree:  (C.UniffiCallbackInterfaceFree)(C.slatedb_uniffi_metrics_cgo_dispatchCallbackInterfaceUpDownCounterFree),
	uniffiClone: (C.UniffiCallbackInterfaceClone)(C.slatedb_uniffi_metrics_cgo_dispatchCallbackInterfaceUpDownCounterClone),
	increment:   (C.UniffiCallbackInterfaceUpDownCounterMethod0)(C.slatedb_uniffi_metrics_cgo_dispatchCallbackInterfaceUpDownCounterMethod0),
}

//export slatedb_uniffi_metrics_cgo_dispatchCallbackInterfaceUpDownCounterFree
func slatedb_uniffi_metrics_cgo_dispatchCallbackInterfaceUpDownCounterFree(handle C.uint64_t) {
	FfiConverterUpDownCounterINSTANCE.handleMap.remove(uint64(handle))
}

//export slatedb_uniffi_metrics_cgo_dispatchCallbackInterfaceUpDownCounterClone
func slatedb_uniffi_metrics_cgo_dispatchCallbackInterfaceUpDownCounterClone(handle C.uint64_t) C.uint64_t {
	val, ok := FfiConverterUpDownCounterINSTANCE.handleMap.tryGet(uint64(handle))
	if !ok {
		panic(fmt.Errorf("no callback in handle map: %d", handle))
	}
	return C.uint64_t(FfiConverterUpDownCounterINSTANCE.handleMap.insert(val))
}

func (c FfiConverterUpDownCounter) register() {
	C.uniffi_slatedb_uniffi_fn_init_callback_vtable_updowncounter(&UniffiVTableCallbackInterfaceUpDownCounterINSTANCE)
}

// Mutable batch of write operations applied atomically by [`crate::Db::write`].
//
// A batch is single-use once submitted to the database.
type WriteBatchInterface interface {
	// Appends a delete operation to the batch.
	Delete(key []byte) error
	// Appends each operation, in order.
	//
	// Every operation is validated first. If any operation is invalid, the batch is left unchanged.
	Extend(ops []WriteOp) error
	// Appends a merge operation to the batch.
	Merge(key []byte, operand []byte) error
	// Appends a merge operation with custom merge options.
	MergeWithOptions(key []byte, operand []byte, options MergeOptions) error
	// Appends a put operation to the batch.
	Put(key []byte, value []byte) error
	// Appends a put operation with custom put options.
	PutWithOptions(key []byte, value []byte, options PutOptions) error
}

// Mutable batch of write operations applied atomically by [`crate::Db::write`].
//
// A batch is single-use once submitted to the database.
type WriteBatch struct {
	ffiObject FfiObject
}

// Creates an empty write batch.
func NewWriteBatch() *WriteBatch {
	return FfiConverterWriteBatchINSTANCE.Lift(rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint64_t {
		return C.uniffi_slatedb_uniffi_fn_constructor_writebatch_new(_uniffiStatus)
	}))
}

// Appends a delete operation to the batch.
func (_self *WriteBatch) Delete(key []byte) error {
	_pointer := _self.ffiObject.incrementPointer("*WriteBatch")
	defer _self.ffiObject.decrementPointer()
	_, _uniffiErr := rustCallWithError[*Error](FfiConverterError{}, func(_uniffiStatus *C.RustCallStatus) bool {
		C.uniffi_slatedb_uniffi_fn_method_writebatch_delete(
			_pointer, FfiConverterBytesINSTANCE.Lower(key), _uniffiStatus)
		return false
	})
	return _uniffiErr.AsError()
}

// Appends each operation, in order.
//
// Every operation is validated first. If any operation is invalid, the batch is left unchanged.
func (_self *WriteBatch) Extend(ops []WriteOp) error {
	_pointer := _self.ffiObject.incrementPointer("*WriteBatch")
	defer _self.ffiObject.decrementPointer()
	_, _uniffiErr := rustCallWithError[*Error](FfiConverterError{}, func(_uniffiStatus *C.RustCallStatus) bool {
		C.uniffi_slatedb_uniffi_fn_method_writebatch_extend(
			_pointer, FfiConverterSequenceWriteOpINSTANCE.Lower(ops), _uniffiStatus)
		return false
	})
	return _uniffiErr.AsError()
}

// Appends a merge operation to the batch.
func (_self *WriteBatch) Merge(key []byte, operand []byte) error {
	_pointer := _self.ffiObject.incrementPointer("*WriteBatch")
	defer _self.ffiObject.decrementPointer()
	_, _uniffiErr := rustCallWithError[*Error](FfiConverterError{}, func(_uniffiStatus *C.RustCallStatus) bool {
		C.uniffi_slatedb_uniffi_fn_method_writebatch_merge(
			_pointer, FfiConverterBytesINSTANCE.Lower(key), FfiConverterBytesINSTANCE.Lower(operand), _uniffiStatus)
		return false
	})
	return _uniffiErr.AsError()
}

// Appends a merge operation with custom merge options.
func (_self *WriteBatch) MergeWithOptions(key []byte, operand []byte, options MergeOptions) error {
	_pointer := _self.ffiObject.incrementPointer("*WriteBatch")
	defer _self.ffiObject.decrementPointer()
	_, _uniffiErr := rustCallWithError[*Error](FfiConverterError{}, func(_uniffiStatus *C.RustCallStatus) bool {
		C.uniffi_slatedb_uniffi_fn_method_writebatch_merge_with_options(
			_pointer, FfiConverterBytesINSTANCE.Lower(key), FfiConverterBytesINSTANCE.Lower(operand), FfiConverterMergeOptionsINSTANCE.Lower(options), _uniffiStatus)
		return false
	})
	return _uniffiErr.AsError()
}

// Appends a put operation to the batch.
func (_self *WriteBatch) Put(key []byte, value []byte) error {
	_pointer := _self.ffiObject.incrementPointer("*WriteBatch")
	defer _self.ffiObject.decrementPointer()
	_, _uniffiErr := rustCallWithError[*Error](FfiConverterError{}, func(_uniffiStatus *C.RustCallStatus) bool {
		C.uniffi_slatedb_uniffi_fn_method_writebatch_put(
			_pointer, FfiConverterBytesINSTANCE.Lower(key), FfiConverterBytesINSTANCE.Lower(value), _uniffiStatus)
		return false
	})
	return _uniffiErr.AsError()
}

// Appends a put operation with custom put options.
func (_self *WriteBatch) PutWithOptions(key []byte, value []byte, options PutOptions) error {
	_pointer := _self.ffiObject.incrementPointer("*WriteBatch")
	defer _self.ffiObject.decrementPointer()
	_, _uniffiErr := rustCallWithError[*Error](FfiConverterError{}, func(_uniffiStatus *C.RustCallStatus) bool {
		C.uniffi_slatedb_uniffi_fn_method_writebatch_put_with_options(
			_pointer, FfiConverterBytesINSTANCE.Lower(key), FfiConverterBytesINSTANCE.Lower(value), FfiConverterPutOptionsINSTANCE.Lower(options), _uniffiStatus)
		return false
	})
	return _uniffiErr.AsError()
}
func (object *WriteBatch) Destroy() {
	runtime.SetFinalizer(object, nil)
	object.ffiObject.destroy()
}

type FfiConverterWriteBatch struct{}

var FfiConverterWriteBatchINSTANCE = FfiConverterWriteBatch{}

func (c FfiConverterWriteBatch) Lift(handle C.uint64_t) *WriteBatch {
	result := &WriteBatch{
		newFfiObject(
			handle,
			func(handle C.uint64_t, status *C.RustCallStatus) C.uint64_t {
				return C.uniffi_slatedb_uniffi_fn_clone_writebatch(handle, status)
			},
			func(handle C.uint64_t, status *C.RustCallStatus) {
				C.uniffi_slatedb_uniffi_fn_free_writebatch(handle, status)
			},
		),
	}
	runtime.SetFinalizer(result, (*WriteBatch).Destroy)
	return result
}

func (c FfiConverterWriteBatch) Read(reader io.Reader) *WriteBatch {
	return c.Lift(C.uint64_t(readUint64(reader)))
}

func (c FfiConverterWriteBatch) Lower(value *WriteBatch) C.uint64_t {
	// TODO: this is bad - all synchronization from ObjectRuntime.go is discarded here,
	// because the handle will be decremented immediately after this function returns,
	// and someone will be left holding onto a non-locked handle.
	handle := value.ffiObject.incrementPointer("*WriteBatch")
	defer value.ffiObject.decrementPointer()
	return handle
}

func (c FfiConverterWriteBatch) Write(writer io.Writer, value *WriteBatch) {
	writeUint64(writer, uint64(c.Lower(value)))
}

func LiftFromExternalWriteBatch(handle uint64) *WriteBatch {
	return FfiConverterWriteBatchINSTANCE.Lift(C.uint64_t(handle))
}

func LowerToExternalWriteBatch(value *WriteBatch) uint64 {
	return uint64(FfiConverterWriteBatchINSTANCE.Lower(value))
}

type FfiDestroyerWriteBatch struct{}

func (_ FfiDestroyerWriteBatch) Destroy(value *WriteBatch) {
	value.Destroy()
}

// Handle returned by a successful write.
type WriteHandleInterface interface {
	// Waits until the write has been durably persisted.
	AwaitDurable() error
	// Returns the creation timestamp assigned to the write.
	CreateTs() int64
	// Returns the sequence number assigned to the write.
	Seqnum() uint64
}

// Handle returned by a successful write.
type WriteHandle struct {
	ffiObject FfiObject
}

// Waits until the write has been durably persisted.
func (_self *WriteHandle) AwaitDurable() error {
	_pointer := _self.ffiObject.incrementPointer("*WriteHandle")
	defer _self.ffiObject.decrementPointer()
	_, err := uniffiRustCallAsync[*Error](
		FfiConverterErrorINSTANCE,
		// completeFn
		func(handle C.uint64_t, status *C.RustCallStatus) struct{} {
			C.ffi_slatedb_uniffi_rust_future_complete_void(handle, status)
			return struct{}{}
		},
		// liftFn
		func(_ struct{}) struct{} { return struct{}{} },
		C.uniffi_slatedb_uniffi_fn_method_writehandle_await_durable(
			_pointer),
		// pollFn
		func(handle C.uint64_t, continuation C.UniffiRustFutureContinuationCallback, data C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_poll_void(handle, continuation, data)
		},
		// freeFn
		func(handle C.uint64_t) {
			C.ffi_slatedb_uniffi_rust_future_free_void(handle)
		},
	)

	if err == nil {
		return nil
	}

	return err
}

// Returns the creation timestamp assigned to the write.
func (_self *WriteHandle) CreateTs() int64 {
	_pointer := _self.ffiObject.incrementPointer("*WriteHandle")
	defer _self.ffiObject.decrementPointer()
	return FfiConverterInt64INSTANCE.Lift(rustCall(func(_uniffiStatus *C.RustCallStatus) C.int64_t {
		return C.uniffi_slatedb_uniffi_fn_method_writehandle_create_ts(
			_pointer, _uniffiStatus)
	}))
}

// Returns the sequence number assigned to the write.
func (_self *WriteHandle) Seqnum() uint64 {
	_pointer := _self.ffiObject.incrementPointer("*WriteHandle")
	defer _self.ffiObject.decrementPointer()
	return FfiConverterUint64INSTANCE.Lift(rustCall(func(_uniffiStatus *C.RustCallStatus) C.uint64_t {
		return C.uniffi_slatedb_uniffi_fn_method_writehandle_seqnum(
			_pointer, _uniffiStatus)
	}))
}
func (object *WriteHandle) Destroy() {
	runtime.SetFinalizer(object, nil)
	object.ffiObject.destroy()
}

type FfiConverterWriteHandle struct{}

var FfiConverterWriteHandleINSTANCE = FfiConverterWriteHandle{}

func (c FfiConverterWriteHandle) Lift(handle C.uint64_t) *WriteHandle {
	result := &WriteHandle{
		newFfiObject(
			handle,
			func(handle C.uint64_t, status *C.RustCallStatus) C.uint64_t {
				return C.uniffi_slatedb_uniffi_fn_clone_writehandle(handle, status)
			},
			func(handle C.uint64_t, status *C.RustCallStatus) {
				C.uniffi_slatedb_uniffi_fn_free_writehandle(handle, status)
			},
		),
	}
	runtime.SetFinalizer(result, (*WriteHandle).Destroy)
	return result
}

func (c FfiConverterWriteHandle) Read(reader io.Reader) *WriteHandle {
	return c.Lift(C.uint64_t(readUint64(reader)))
}

func (c FfiConverterWriteHandle) Lower(value *WriteHandle) C.uint64_t {
	// TODO: this is bad - all synchronization from ObjectRuntime.go is discarded here,
	// because the handle will be decremented immediately after this function returns,
	// and someone will be left holding onto a non-locked handle.
	handle := value.ffiObject.incrementPointer("*WriteHandle")
	defer value.ffiObject.decrementPointer()
	return handle
}

func (c FfiConverterWriteHandle) Write(writer io.Writer, value *WriteHandle) {
	writeUint64(writer, uint64(c.Lower(value)))
}

func LiftFromExternalWriteHandle(handle uint64) *WriteHandle {
	return FfiConverterWriteHandleINSTANCE.Lift(C.uint64_t(handle))
}

func LowerToExternalWriteHandle(value *WriteHandle) uint64 {
	return uint64(FfiConverterWriteHandleINSTANCE.Lower(value))
}

type FfiDestroyerWriteHandle struct{}

func (_ FfiDestroyerWriteHandle) Destroy(value *WriteHandle) {
	value.Destroy()
}

// What the block cache keeps of the SSTs this database writes: the targets a
// memtable flush caches and the targets a compaction's output caches. An
// empty list caches nothing on that path. The engine's default caches every
// data block, the index and the filters on flush, and the index and filters
// on compaction output.
type BlockCachePolicy struct {
	FlushTargets            []CacheTarget
	CompactionOutputTargets []CacheTarget
}

func (r *BlockCachePolicy) Destroy() {
	FfiDestroyerSequenceCacheTarget{}.Destroy(r.FlushTargets)
	FfiDestroyerSequenceCacheTarget{}.Destroy(r.CompactionOutputTargets)
}

type FfiConverterBlockCachePolicy struct{}

var FfiConverterBlockCachePolicyINSTANCE = FfiConverterBlockCachePolicy{}

func (c FfiConverterBlockCachePolicy) Lift(rb RustBufferI) BlockCachePolicy {
	return LiftFromRustBuffer[BlockCachePolicy](c, rb)
}

func (c FfiConverterBlockCachePolicy) Read(reader io.Reader) BlockCachePolicy {
	return BlockCachePolicy{
		FfiConverterSequenceCacheTargetINSTANCE.Read(reader),
		FfiConverterSequenceCacheTargetINSTANCE.Read(reader),
	}
}

func (c FfiConverterBlockCachePolicy) Lower(value BlockCachePolicy) C.RustBuffer {
	return LowerIntoRustBuffer[BlockCachePolicy](c, value)
}

func (c FfiConverterBlockCachePolicy) LowerExternal(value BlockCachePolicy) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[BlockCachePolicy](c, value))
}

func (c FfiConverterBlockCachePolicy) Write(writer io.Writer, value BlockCachePolicy) {
	FfiConverterSequenceCacheTargetINSTANCE.Write(writer, value.FlushTargets)
	FfiConverterSequenceCacheTargetINSTANCE.Write(writer, value.CompactionOutputTargets)
}

type FfiDestroyerBlockCachePolicy struct{}

func (_ FfiDestroyerBlockCachePolicy) Destroy(value BlockCachePolicy) {
	value.Destroy()
}

// Options controlling how a bloom filter policy is constructed.
//
// Pass an optional prefix extractor as a separate constructor parameter; it
// is kept out of this record because uniffi cannot marshal a trait object
// inside a record across every target language.
type BloomFilterOptions struct {
	// Average bits stored per inserted key. Higher values lower the false
	// positive rate at the cost of filter size.
	BitsPerKey uint32
	// When `true`, hashes the full key into the filter so point lookups can
	// probe it. Defaults to `true`.
	WholeKeyFiltering bool
}

func (r *BloomFilterOptions) Destroy() {
	FfiDestroyerUint32{}.Destroy(r.BitsPerKey)
	FfiDestroyerBool{}.Destroy(r.WholeKeyFiltering)
}

type FfiConverterBloomFilterOptions struct{}

var FfiConverterBloomFilterOptionsINSTANCE = FfiConverterBloomFilterOptions{}

func (c FfiConverterBloomFilterOptions) Lift(rb RustBufferI) BloomFilterOptions {
	return LiftFromRustBuffer[BloomFilterOptions](c, rb)
}

func (c FfiConverterBloomFilterOptions) Read(reader io.Reader) BloomFilterOptions {
	return BloomFilterOptions{
		FfiConverterUint32INSTANCE.Read(reader),
		FfiConverterBoolINSTANCE.Read(reader),
	}
}

func (c FfiConverterBloomFilterOptions) Lower(value BloomFilterOptions) C.RustBuffer {
	return LowerIntoRustBuffer[BloomFilterOptions](c, value)
}

func (c FfiConverterBloomFilterOptions) LowerExternal(value BloomFilterOptions) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[BloomFilterOptions](c, value))
}

func (c FfiConverterBloomFilterOptions) Write(writer io.Writer, value BloomFilterOptions) {
	FfiConverterUint32INSTANCE.Write(writer, value.BitsPerKey)
	FfiConverterBoolINSTANCE.Write(writer, value.WholeKeyFiltering)
}

type FfiDestroyerBloomFilterOptions struct{}

func (_ FfiDestroyerBloomFilterOptions) Destroy(value BloomFilterOptions) {
	value.Destroy()
}

// Checkpoint metadata stored in a manifest.
type Checkpoint struct {
	// Checkpoint UUID string.
	Id string
	// Referenced manifest ID.
	ManifestId uint64
	// Expiration time as Unix UTC seconds, if present.
	ExpireTimeSecs *int64
	// Creation time as Unix UTC seconds.
	CreateTimeSecs int64
	// Optional checkpoint name.
	Name *string
}

func (r *Checkpoint) Destroy() {
	FfiDestroyerString{}.Destroy(r.Id)
	FfiDestroyerUint64{}.Destroy(r.ManifestId)
	FfiDestroyerOptionalInt64{}.Destroy(r.ExpireTimeSecs)
	FfiDestroyerInt64{}.Destroy(r.CreateTimeSecs)
	FfiDestroyerOptionalString{}.Destroy(r.Name)
}

type FfiConverterCheckpoint struct{}

var FfiConverterCheckpointINSTANCE = FfiConverterCheckpoint{}

func (c FfiConverterCheckpoint) Lift(rb RustBufferI) Checkpoint {
	return LiftFromRustBuffer[Checkpoint](c, rb)
}

func (c FfiConverterCheckpoint) Read(reader io.Reader) Checkpoint {
	return Checkpoint{
		FfiConverterStringINSTANCE.Read(reader),
		FfiConverterUint64INSTANCE.Read(reader),
		FfiConverterOptionalInt64INSTANCE.Read(reader),
		FfiConverterInt64INSTANCE.Read(reader),
		FfiConverterOptionalStringINSTANCE.Read(reader),
	}
}

func (c FfiConverterCheckpoint) Lower(value Checkpoint) C.RustBuffer {
	return LowerIntoRustBuffer[Checkpoint](c, value)
}

func (c FfiConverterCheckpoint) LowerExternal(value Checkpoint) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[Checkpoint](c, value))
}

func (c FfiConverterCheckpoint) Write(writer io.Writer, value Checkpoint) {
	FfiConverterStringINSTANCE.Write(writer, value.Id)
	FfiConverterUint64INSTANCE.Write(writer, value.ManifestId)
	FfiConverterOptionalInt64INSTANCE.Write(writer, value.ExpireTimeSecs)
	FfiConverterInt64INSTANCE.Write(writer, value.CreateTimeSecs)
	FfiConverterOptionalStringINSTANCE.Write(writer, value.Name)
}

type FfiDestroyerCheckpoint struct{}

func (_ FfiDestroyerCheckpoint) Destroy(value Checkpoint) {
	value.Destroy()
}

type CheckpointCreateResult struct {
	// The id of the created checkpoint.
	Id string
	// The manifest id referenced by the created checkpoint.
	ManifestId uint64
}

func (r *CheckpointCreateResult) Destroy() {
	FfiDestroyerString{}.Destroy(r.Id)
	FfiDestroyerUint64{}.Destroy(r.ManifestId)
}

type FfiConverterCheckpointCreateResult struct{}

var FfiConverterCheckpointCreateResultINSTANCE = FfiConverterCheckpointCreateResult{}

func (c FfiConverterCheckpointCreateResult) Lift(rb RustBufferI) CheckpointCreateResult {
	return LiftFromRustBuffer[CheckpointCreateResult](c, rb)
}

func (c FfiConverterCheckpointCreateResult) Read(reader io.Reader) CheckpointCreateResult {
	return CheckpointCreateResult{
		FfiConverterStringINSTANCE.Read(reader),
		FfiConverterUint64INSTANCE.Read(reader),
	}
}

func (c FfiConverterCheckpointCreateResult) Lower(value CheckpointCreateResult) C.RustBuffer {
	return LowerIntoRustBuffer[CheckpointCreateResult](c, value)
}

func (c FfiConverterCheckpointCreateResult) LowerExternal(value CheckpointCreateResult) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[CheckpointCreateResult](c, value))
}

func (c FfiConverterCheckpointCreateResult) Write(writer io.Writer, value CheckpointCreateResult) {
	FfiConverterStringINSTANCE.Write(writer, value.Id)
	FfiConverterUint64INSTANCE.Write(writer, value.ManifestId)
}

type FfiDestroyerCheckpointCreateResult struct{}

func (_ FfiDestroyerCheckpointCreateResult) Destroy(value CheckpointCreateResult) {
	value.Destroy()
}

// Specify options to provide when creating a checkpoint.
type CheckpointOptions struct {
	// Optionally specifies the lifetime of the checkpoint to create. The expire time will be
	// set to the current wallclock time plus the specified lifetime. If lifetime is None, then
	// the checkpoint is created without an expiry time.
	LifetimeMs *uint64
	// Optionally specifies an existing checkpoint to use as the source for this checkpoint. This
	// is useful for users to establish checkpoints from existing checkpoints, but with a different
	// lifecycle and/or metadata.
	Source *string
	// Optionally specifies a name for the checkpoint. Can be used to list the checkpoints.
	Name *string
}

func (r *CheckpointOptions) Destroy() {
	FfiDestroyerOptionalUint64{}.Destroy(r.LifetimeMs)
	FfiDestroyerOptionalString{}.Destroy(r.Source)
	FfiDestroyerOptionalString{}.Destroy(r.Name)
}

type FfiConverterCheckpointOptions struct{}

var FfiConverterCheckpointOptionsINSTANCE = FfiConverterCheckpointOptions{}

func (c FfiConverterCheckpointOptions) Lift(rb RustBufferI) CheckpointOptions {
	return LiftFromRustBuffer[CheckpointOptions](c, rb)
}

func (c FfiConverterCheckpointOptions) Read(reader io.Reader) CheckpointOptions {
	return CheckpointOptions{
		FfiConverterOptionalUint64INSTANCE.Read(reader),
		FfiConverterOptionalStringINSTANCE.Read(reader),
		FfiConverterOptionalStringINSTANCE.Read(reader),
	}
}

func (c FfiConverterCheckpointOptions) Lower(value CheckpointOptions) C.RustBuffer {
	return LowerIntoRustBuffer[CheckpointOptions](c, value)
}

func (c FfiConverterCheckpointOptions) LowerExternal(value CheckpointOptions) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[CheckpointOptions](c, value))
}

func (c FfiConverterCheckpointOptions) Write(writer io.Writer, value CheckpointOptions) {
	FfiConverterOptionalUint64INSTANCE.Write(writer, value.LifetimeMs)
	FfiConverterOptionalStringINSTANCE.Write(writer, value.Source)
	FfiConverterOptionalStringINSTANCE.Write(writer, value.Name)
}

type FfiDestroyerCheckpointOptions struct{}

func (_ FfiDestroyerCheckpointOptions) Destroy(value CheckpointOptions) {
	value.Destroy()
}

type CloneSourceSpec struct {
	// Path to the source database.
	Path string
	// Optional checkpoint UUID string; when `None` the latest state is used.
	Checkpoint *string
	// Optional key range to restrict the visible keys from this source.
	ProjectionRange *KeyRange
}

func (r *CloneSourceSpec) Destroy() {
	FfiDestroyerString{}.Destroy(r.Path)
	FfiDestroyerOptionalString{}.Destroy(r.Checkpoint)
	FfiDestroyerOptionalKeyRange{}.Destroy(r.ProjectionRange)
}

type FfiConverterCloneSourceSpec struct{}

var FfiConverterCloneSourceSpecINSTANCE = FfiConverterCloneSourceSpec{}

func (c FfiConverterCloneSourceSpec) Lift(rb RustBufferI) CloneSourceSpec {
	return LiftFromRustBuffer[CloneSourceSpec](c, rb)
}

func (c FfiConverterCloneSourceSpec) Read(reader io.Reader) CloneSourceSpec {
	return CloneSourceSpec{
		FfiConverterStringINSTANCE.Read(reader),
		FfiConverterOptionalStringINSTANCE.Read(reader),
		FfiConverterOptionalKeyRangeINSTANCE.Read(reader),
	}
}

func (c FfiConverterCloneSourceSpec) Lower(value CloneSourceSpec) C.RustBuffer {
	return LowerIntoRustBuffer[CloneSourceSpec](c, value)
}

func (c FfiConverterCloneSourceSpec) LowerExternal(value CloneSourceSpec) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[CloneSourceSpec](c, value))
}

func (c FfiConverterCloneSourceSpec) Write(writer io.Writer, value CloneSourceSpec) {
	FfiConverterStringINSTANCE.Write(writer, value.Path)
	FfiConverterOptionalStringINSTANCE.Write(writer, value.Checkpoint)
	FfiConverterOptionalKeyRangeINSTANCE.Write(writer, value.ProjectionRange)
}

type FfiDestroyerCloneSourceSpec struct{}

func (_ FfiDestroyerCloneSourceSpec) Destroy(value CloneSourceSpec) {
	value.Destroy()
}

// Options controlling how a database is shut down.
type CloseOptions struct {
	// The final flush to perform before shutdown. When `None`, no final flush is
	// triggered and writes that are not durable may be lost.
	FlushType *FlushType
}

func (r *CloseOptions) Destroy() {
	FfiDestroyerOptionalFlushType{}.Destroy(r.FlushType)
}

type FfiConverterCloseOptions struct{}

var FfiConverterCloseOptionsINSTANCE = FfiConverterCloseOptions{}

func (c FfiConverterCloseOptions) Lift(rb RustBufferI) CloseOptions {
	return LiftFromRustBuffer[CloseOptions](c, rb)
}

func (c FfiConverterCloseOptions) Read(reader io.Reader) CloseOptions {
	return CloseOptions{
		FfiConverterOptionalFlushTypeINSTANCE.Read(reader),
	}
}

func (c FfiConverterCloseOptions) Lower(value CloseOptions) C.RustBuffer {
	return LowerIntoRustBuffer[CloseOptions](c, value)
}

func (c FfiConverterCloseOptions) LowerExternal(value CloseOptions) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[CloseOptions](c, value))
}

func (c FfiConverterCloseOptions) Write(writer io.Writer, value CloseOptions) {
	FfiConverterOptionalFlushTypeINSTANCE.Write(writer, value.FlushType)
}

type FfiDestroyerCloseOptions struct{}

func (_ FfiDestroyerCloseOptions) Destroy(value CloseOptions) {
	value.Destroy()
}

// Canonical compaction record.
type Compaction struct {
	// Compaction ULID string.
	Id string
	// Compaction spec.
	Spec CompactionSpec
	// Bytes processed so far.
	BytesProcessed uint64
	// Current compaction status.
	Status CompactionStatus
	// Output SSTs produced so far.
	OutputSsts []SsTableHandle
	// Whether the compaction is active.
	Active bool
}

func (r *Compaction) Destroy() {
	FfiDestroyerString{}.Destroy(r.Id)
	FfiDestroyerCompactionSpec{}.Destroy(r.Spec)
	FfiDestroyerUint64{}.Destroy(r.BytesProcessed)
	FfiDestroyerCompactionStatus{}.Destroy(r.Status)
	FfiDestroyerSequenceSsTableHandle{}.Destroy(r.OutputSsts)
	FfiDestroyerBool{}.Destroy(r.Active)
}

type FfiConverterCompaction struct{}

var FfiConverterCompactionINSTANCE = FfiConverterCompaction{}

func (c FfiConverterCompaction) Lift(rb RustBufferI) Compaction {
	return LiftFromRustBuffer[Compaction](c, rb)
}

func (c FfiConverterCompaction) Read(reader io.Reader) Compaction {
	return Compaction{
		FfiConverterStringINSTANCE.Read(reader),
		FfiConverterCompactionSpecINSTANCE.Read(reader),
		FfiConverterUint64INSTANCE.Read(reader),
		FfiConverterCompactionStatusINSTANCE.Read(reader),
		FfiConverterSequenceSsTableHandleINSTANCE.Read(reader),
		FfiConverterBoolINSTANCE.Read(reader),
	}
}

func (c FfiConverterCompaction) Lower(value Compaction) C.RustBuffer {
	return LowerIntoRustBuffer[Compaction](c, value)
}

func (c FfiConverterCompaction) LowerExternal(value Compaction) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[Compaction](c, value))
}

func (c FfiConverterCompaction) Write(writer io.Writer, value Compaction) {
	FfiConverterStringINSTANCE.Write(writer, value.Id)
	FfiConverterCompactionSpecINSTANCE.Write(writer, value.Spec)
	FfiConverterUint64INSTANCE.Write(writer, value.BytesProcessed)
	FfiConverterCompactionStatusINSTANCE.Write(writer, value.Status)
	FfiConverterSequenceSsTableHandleINSTANCE.Write(writer, value.OutputSsts)
	FfiConverterBoolINSTANCE.Write(writer, value.Active)
}

type FfiDestroyerCompaction struct{}

func (_ FfiDestroyerCompaction) Destroy(value Compaction) {
	value.Destroy()
}

// Options for a compaction worker, embedded in a compactor through
// [`CompactorOptions::worker`] or run standalone through
// [`crate::Admin::run_compaction_worker`], mirroring SlateDB's
// `CompactionWorkerOptions`. Durations are milliseconds.
type CompactionWorkerOptions struct {
	// How many compactions one worker may hold at once.
	MaxConcurrentCompactions uint64
	// How often the worker polls for new compactions.
	CompactionsPollIntervalMs uint64
	// How often the worker heartbeats the compactions it owns.
	HeartbeatIntervalMs uint64
	// Maximum size of an output SST before a new one is started.
	MaxSstSize uint64
	// How many block fetches run concurrently per input SST.
	MaxFetchTasks uint64
	// Target bytes per read-ahead request while iterating input SSTs.
	BytesToFetch uint64
	// How many key-range subcompactions one compaction may be split into;
	// a value of 1 or less disables splitting.
	MaxSubcompactions uint64
	// Write a bloom filter for an SST with at least this many keys. Must
	// match the writer's `min_filter_keys`.
	MinFilterKeys uint32
	// Compression for the SSTs the worker writes. Must match the writer's
	// `compression_codec`.
	CompressionCodec *CompressionCodec
}

func (r *CompactionWorkerOptions) Destroy() {
	FfiDestroyerUint64{}.Destroy(r.MaxConcurrentCompactions)
	FfiDestroyerUint64{}.Destroy(r.CompactionsPollIntervalMs)
	FfiDestroyerUint64{}.Destroy(r.HeartbeatIntervalMs)
	FfiDestroyerUint64{}.Destroy(r.MaxSstSize)
	FfiDestroyerUint64{}.Destroy(r.MaxFetchTasks)
	FfiDestroyerUint64{}.Destroy(r.BytesToFetch)
	FfiDestroyerUint64{}.Destroy(r.MaxSubcompactions)
	FfiDestroyerUint32{}.Destroy(r.MinFilterKeys)
	FfiDestroyerOptionalCompressionCodec{}.Destroy(r.CompressionCodec)
}

type FfiConverterCompactionWorkerOptions struct{}

var FfiConverterCompactionWorkerOptionsINSTANCE = FfiConverterCompactionWorkerOptions{}

func (c FfiConverterCompactionWorkerOptions) Lift(rb RustBufferI) CompactionWorkerOptions {
	return LiftFromRustBuffer[CompactionWorkerOptions](c, rb)
}

func (c FfiConverterCompactionWorkerOptions) Read(reader io.Reader) CompactionWorkerOptions {
	return CompactionWorkerOptions{
		FfiConverterUint64INSTANCE.Read(reader),
		FfiConverterUint64INSTANCE.Read(reader),
		FfiConverterUint64INSTANCE.Read(reader),
		FfiConverterUint64INSTANCE.Read(reader),
		FfiConverterUint64INSTANCE.Read(reader),
		FfiConverterUint64INSTANCE.Read(reader),
		FfiConverterUint64INSTANCE.Read(reader),
		FfiConverterUint32INSTANCE.Read(reader),
		FfiConverterOptionalCompressionCodecINSTANCE.Read(reader),
	}
}

func (c FfiConverterCompactionWorkerOptions) Lower(value CompactionWorkerOptions) C.RustBuffer {
	return LowerIntoRustBuffer[CompactionWorkerOptions](c, value)
}

func (c FfiConverterCompactionWorkerOptions) LowerExternal(value CompactionWorkerOptions) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[CompactionWorkerOptions](c, value))
}

func (c FfiConverterCompactionWorkerOptions) Write(writer io.Writer, value CompactionWorkerOptions) {
	FfiConverterUint64INSTANCE.Write(writer, value.MaxConcurrentCompactions)
	FfiConverterUint64INSTANCE.Write(writer, value.CompactionsPollIntervalMs)
	FfiConverterUint64INSTANCE.Write(writer, value.HeartbeatIntervalMs)
	FfiConverterUint64INSTANCE.Write(writer, value.MaxSstSize)
	FfiConverterUint64INSTANCE.Write(writer, value.MaxFetchTasks)
	FfiConverterUint64INSTANCE.Write(writer, value.BytesToFetch)
	FfiConverterUint64INSTANCE.Write(writer, value.MaxSubcompactions)
	FfiConverterUint32INSTANCE.Write(writer, value.MinFilterKeys)
	FfiConverterOptionalCompressionCodecINSTANCE.Write(writer, value.CompressionCodec)
}

type FfiDestroyerCompactionWorkerOptions struct{}

func (_ FfiDestroyerCompactionWorkerOptions) Destroy(value CompactionWorkerOptions) {
	value.Destroy()
}

// Options for a compactor run through [`crate::Admin::run_compactor`],
// mirroring SlateDB's `CompactorOptions`. Durations are milliseconds.
type CompactorOptions struct {
	// How often the compactor polls the manifest and decides whether a
	// compaction must be scheduled.
	PollIntervalMs uint64
	// How long a manifest update is retried before giving up.
	ManifestUpdateTimeoutMs uint64
	// The maximum number of compactions in flight at once.
	MaxConcurrentCompactions uint64
	// Whether non-overlapping input SSTs may be moved into the destination
	// sorted run without being rewritten. A trivial move removes no
	// tombstones and applies no compaction filter or merge.
	EnableTrivialMove bool
	// Scheduler-specific options as string key/value pairs.
	SchedulerOptions map[string]string
	// Options for the compaction worker embedded in the compactor. Unset
	// runs no embedded worker, for a deployment whose workers are separate
	// processes ([`crate::Admin::run_compaction_worker`]); nothing in this
	// process then executes the compactions the compactor schedules.
	Worker *CompactionWorkerOptions
	// How often compactions marked `Compacted` are committed to the manifest.
	CommitCompactedIntervalMs uint64
	// How long the compactor's checkpoint protects input SSTs after a
	// manifest replaces them with compacted output. A read that began before
	// that manifest and outlives this lifetime may fail once GC deletes an
	// input SST.
	CheckpointLifetimeMs uint64
	// How long a `Running` compaction may go without a worker heartbeat
	// before the coordinator reclaims it for another worker.
	WorkerHeartbeatTimeoutMs uint64
	// Wrapper-level retries for a single object-store operation; `None`
	// retries transient errors indefinitely.
	ObjectStoreMaxRetries *uint32
}

func (r *CompactorOptions) Destroy() {
	FfiDestroyerUint64{}.Destroy(r.PollIntervalMs)
	FfiDestroyerUint64{}.Destroy(r.ManifestUpdateTimeoutMs)
	FfiDestroyerUint64{}.Destroy(r.MaxConcurrentCompactions)
	FfiDestroyerBool{}.Destroy(r.EnableTrivialMove)
	FfiDestroyerMapStringString{}.Destroy(r.SchedulerOptions)
	FfiDestroyerOptionalCompactionWorkerOptions{}.Destroy(r.Worker)
	FfiDestroyerUint64{}.Destroy(r.CommitCompactedIntervalMs)
	FfiDestroyerUint64{}.Destroy(r.CheckpointLifetimeMs)
	FfiDestroyerUint64{}.Destroy(r.WorkerHeartbeatTimeoutMs)
	FfiDestroyerOptionalUint32{}.Destroy(r.ObjectStoreMaxRetries)
}

type FfiConverterCompactorOptions struct{}

var FfiConverterCompactorOptionsINSTANCE = FfiConverterCompactorOptions{}

func (c FfiConverterCompactorOptions) Lift(rb RustBufferI) CompactorOptions {
	return LiftFromRustBuffer[CompactorOptions](c, rb)
}

func (c FfiConverterCompactorOptions) Read(reader io.Reader) CompactorOptions {
	return CompactorOptions{
		FfiConverterUint64INSTANCE.Read(reader),
		FfiConverterUint64INSTANCE.Read(reader),
		FfiConverterUint64INSTANCE.Read(reader),
		FfiConverterBoolINSTANCE.Read(reader),
		FfiConverterMapStringStringINSTANCE.Read(reader),
		FfiConverterOptionalCompactionWorkerOptionsINSTANCE.Read(reader),
		FfiConverterUint64INSTANCE.Read(reader),
		FfiConverterUint64INSTANCE.Read(reader),
		FfiConverterUint64INSTANCE.Read(reader),
		FfiConverterOptionalUint32INSTANCE.Read(reader),
	}
}

func (c FfiConverterCompactorOptions) Lower(value CompactorOptions) C.RustBuffer {
	return LowerIntoRustBuffer[CompactorOptions](c, value)
}

func (c FfiConverterCompactorOptions) LowerExternal(value CompactorOptions) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[CompactorOptions](c, value))
}

func (c FfiConverterCompactorOptions) Write(writer io.Writer, value CompactorOptions) {
	FfiConverterUint64INSTANCE.Write(writer, value.PollIntervalMs)
	FfiConverterUint64INSTANCE.Write(writer, value.ManifestUpdateTimeoutMs)
	FfiConverterUint64INSTANCE.Write(writer, value.MaxConcurrentCompactions)
	FfiConverterBoolINSTANCE.Write(writer, value.EnableTrivialMove)
	FfiConverterMapStringStringINSTANCE.Write(writer, value.SchedulerOptions)
	FfiConverterOptionalCompactionWorkerOptionsINSTANCE.Write(writer, value.Worker)
	FfiConverterUint64INSTANCE.Write(writer, value.CommitCompactedIntervalMs)
	FfiConverterUint64INSTANCE.Write(writer, value.CheckpointLifetimeMs)
	FfiConverterUint64INSTANCE.Write(writer, value.WorkerHeartbeatTimeoutMs)
	FfiConverterOptionalUint32INSTANCE.Write(writer, value.ObjectStoreMaxRetries)
}

type FfiDestroyerCompactorOptions struct{}

func (_ FfiDestroyerCompactorOptions) Destroy(value CompactorOptions) {
	value.Destroy()
}

// Read-only compactor state view.
type CompactorStateView struct {
	// Latest compactions file, if present.
	Compactions *VersionedCompactions
	// Latest manifest file.
	Manifest VersionedManifest
}

func (r *CompactorStateView) Destroy() {
	FfiDestroyerOptionalVersionedCompactions{}.Destroy(r.Compactions)
	FfiDestroyerVersionedManifest{}.Destroy(r.Manifest)
}

type FfiConverterCompactorStateView struct{}

var FfiConverterCompactorStateViewINSTANCE = FfiConverterCompactorStateView{}

func (c FfiConverterCompactorStateView) Lift(rb RustBufferI) CompactorStateView {
	return LiftFromRustBuffer[CompactorStateView](c, rb)
}

func (c FfiConverterCompactorStateView) Read(reader io.Reader) CompactorStateView {
	return CompactorStateView{
		FfiConverterOptionalVersionedCompactionsINSTANCE.Read(reader),
		FfiConverterVersionedManifestINSTANCE.Read(reader),
	}
}

func (c FfiConverterCompactorStateView) Lower(value CompactorStateView) C.RustBuffer {
	return LowerIntoRustBuffer[CompactorStateView](c, value)
}

func (c FfiConverterCompactorStateView) LowerExternal(value CompactorStateView) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[CompactorStateView](c, value))
}

func (c FfiConverterCompactorStateView) Write(writer io.Writer, value CompactorStateView) {
	FfiConverterOptionalVersionedCompactionsINSTANCE.Write(writer, value.Compactions)
	FfiConverterVersionedManifestINSTANCE.Write(writer, value.Manifest)
}

type FfiDestroyerCompactorStateView struct{}

func (_ FfiDestroyerCompactorStateView) Destroy(value CompactorStateView) {
	value.Destroy()
}

// Snapshot of the current database lifecycle and durability state.
type DbStatus struct {
	// Highest durable sequence number observed by this handle.
	DurableSeq uint64
	// Present once the handle has been closed.
	CloseReason *CloseReason
	// All segment prefixes (RFC-0024) as of this snapshot: those in the
	// current manifest unioned with those touched in this handle's memtables
	// but not yet flushed. Sorted ascending by prefix and deduplicated; empty
	// when no segment extractor is configured.
	Segments []SegmentPrefix
}

func (r *DbStatus) Destroy() {
	FfiDestroyerUint64{}.Destroy(r.DurableSeq)
	FfiDestroyerOptionalCloseReason{}.Destroy(r.CloseReason)
	FfiDestroyerSequenceSegmentPrefix{}.Destroy(r.Segments)
}

type FfiConverterDbStatus struct{}

var FfiConverterDbStatusINSTANCE = FfiConverterDbStatus{}

func (c FfiConverterDbStatus) Lift(rb RustBufferI) DbStatus {
	return LiftFromRustBuffer[DbStatus](c, rb)
}

func (c FfiConverterDbStatus) Read(reader io.Reader) DbStatus {
	return DbStatus{
		FfiConverterUint64INSTANCE.Read(reader),
		FfiConverterOptionalCloseReasonINSTANCE.Read(reader),
		FfiConverterSequenceSegmentPrefixINSTANCE.Read(reader),
	}
}

func (c FfiConverterDbStatus) Lower(value DbStatus) C.RustBuffer {
	return LowerIntoRustBuffer[DbStatus](c, value)
}

func (c FfiConverterDbStatus) LowerExternal(value DbStatus) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[DbStatus](c, value))
}

func (c FfiConverterDbStatus) Write(writer io.Writer, value DbStatus) {
	FfiConverterUint64INSTANCE.Write(writer, value.DurableSeq)
	FfiConverterOptionalCloseReasonINSTANCE.Write(writer, value.CloseReason)
	FfiConverterSequenceSegmentPrefixINSTANCE.Write(writer, value.Segments)
}

type FfiDestroyerDbStatus struct{}

func (_ FfiDestroyerDbStatus) Destroy(value DbStatus) {
	value.Destroy()
}

// External DB reference recorded in a manifest.
type ExternalDb struct {
	// External database path.
	Path string
	// Source checkpoint UUID string.
	SourceCheckpointId string
	// Final checkpoint UUID string, if present.
	FinalCheckpointId *string
	// SST IDs referenced from the external DB.
	SstIds []SsTableId
}

func (r *ExternalDb) Destroy() {
	FfiDestroyerString{}.Destroy(r.Path)
	FfiDestroyerString{}.Destroy(r.SourceCheckpointId)
	FfiDestroyerOptionalString{}.Destroy(r.FinalCheckpointId)
	FfiDestroyerSequenceSsTableId{}.Destroy(r.SstIds)
}

type FfiConverterExternalDb struct{}

var FfiConverterExternalDbINSTANCE = FfiConverterExternalDb{}

func (c FfiConverterExternalDb) Lift(rb RustBufferI) ExternalDb {
	return LiftFromRustBuffer[ExternalDb](c, rb)
}

func (c FfiConverterExternalDb) Read(reader io.Reader) ExternalDb {
	return ExternalDb{
		FfiConverterStringINSTANCE.Read(reader),
		FfiConverterStringINSTANCE.Read(reader),
		FfiConverterOptionalStringINSTANCE.Read(reader),
		FfiConverterSequenceSsTableIdINSTANCE.Read(reader),
	}
}

func (c FfiConverterExternalDb) Lower(value ExternalDb) C.RustBuffer {
	return LowerIntoRustBuffer[ExternalDb](c, value)
}

func (c FfiConverterExternalDb) LowerExternal(value ExternalDb) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[ExternalDb](c, value))
}

func (c FfiConverterExternalDb) Write(writer io.Writer, value ExternalDb) {
	FfiConverterStringINSTANCE.Write(writer, value.Path)
	FfiConverterStringINSTANCE.Write(writer, value.SourceCheckpointId)
	FfiConverterOptionalStringINSTANCE.Write(writer, value.FinalCheckpointId)
	FfiConverterSequenceSsTableIdINSTANCE.Write(writer, value.SstIds)
}

type FfiDestroyerExternalDb struct{}

func (_ FfiDestroyerExternalDb) Destroy(value ExternalDb) {
	value.Destroy()
}

// Options for an explicit flush request.
type FlushOptions struct {
	// Which storage layer should be flushed.
	FlushType FlushType
}

func (r *FlushOptions) Destroy() {
	FfiDestroyerFlushType{}.Destroy(r.FlushType)
}

type FfiConverterFlushOptions struct{}

var FfiConverterFlushOptionsINSTANCE = FfiConverterFlushOptions{}

func (c FfiConverterFlushOptions) Lift(rb RustBufferI) FlushOptions {
	return LiftFromRustBuffer[FlushOptions](c, rb)
}

func (c FfiConverterFlushOptions) Read(reader io.Reader) FlushOptions {
	return FlushOptions{
		FfiConverterFlushTypeINSTANCE.Read(reader),
	}
}

func (c FfiConverterFlushOptions) Lower(value FlushOptions) C.RustBuffer {
	return LowerIntoRustBuffer[FlushOptions](c, value)
}

func (c FfiConverterFlushOptions) LowerExternal(value FlushOptions) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[FlushOptions](c, value))
}

func (c FfiConverterFlushOptions) Write(writer io.Writer, value FlushOptions) {
	FfiConverterFlushTypeINSTANCE.Write(writer, value.FlushType)
}

type FfiDestroyerFlushOptions struct{}

func (_ FfiDestroyerFlushOptions) Destroy(value FlushOptions) {
	value.Destroy()
}

// Options for configuring Foyer DB cache.
type FoyerCacheOptions struct {
	MaxCapacity uint64
	Shards      uint64
}

func (r *FoyerCacheOptions) Destroy() {
	FfiDestroyerUint64{}.Destroy(r.MaxCapacity)
	FfiDestroyerUint64{}.Destroy(r.Shards)
}

type FfiConverterFoyerCacheOptions struct{}

var FfiConverterFoyerCacheOptionsINSTANCE = FfiConverterFoyerCacheOptions{}

func (c FfiConverterFoyerCacheOptions) Lift(rb RustBufferI) FoyerCacheOptions {
	return LiftFromRustBuffer[FoyerCacheOptions](c, rb)
}

func (c FfiConverterFoyerCacheOptions) Read(reader io.Reader) FoyerCacheOptions {
	return FoyerCacheOptions{
		FfiConverterUint64INSTANCE.Read(reader),
		FfiConverterUint64INSTANCE.Read(reader),
	}
}

func (c FfiConverterFoyerCacheOptions) Lower(value FoyerCacheOptions) C.RustBuffer {
	return LowerIntoRustBuffer[FoyerCacheOptions](c, value)
}

func (c FfiConverterFoyerCacheOptions) LowerExternal(value FoyerCacheOptions) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[FoyerCacheOptions](c, value))
}

func (c FfiConverterFoyerCacheOptions) Write(writer io.Writer, value FoyerCacheOptions) {
	FfiConverterUint64INSTANCE.Write(writer, value.MaxCapacity)
	FfiConverterUint64INSTANCE.Write(writer, value.Shards)
}

type FfiDestroyerFoyerCacheOptions struct{}

func (_ FfiDestroyerFoyerCacheOptions) Destroy(value FoyerCacheOptions) {
	value.Destroy()
}

// Options for configuring a Foyer cache with a memory tier and a disk tier.
//
// The cache drops entries without an error when they arrive faster than it can write them to
// disk. To prevent this, increase `buffer_pool_size` and `flushers`.
type FoyerHybridCacheOptions struct {
	// Directory of the disk tier. The cache creates it if necessary. It must not contain other
	// files, and two open caches must not use the same directory.
	DiskPath string
	// Size of the memory tier in bytes.
	MemoryCapacity uint64
	// Size of the disk tier in bytes. The cache uses it in blocks of 16 MiB and keeps one file
	// open for each block. The minimum is `2 * (flushers + 1)` blocks. The cache does not check
	// that the volume has this much free space. To decrease the size, use an empty directory.
	DiskCapacity uint64
	// When to write entries to disk.
	WritePolicy FoyerWritePolicy
	// Number of concurrent disk writers. The default is 1.
	Flushers *uint64
	// Total size in bytes of the write buffers, which the flushers share equally. An entry must
	// fit in the buffer of one flusher. The cache allocates two times this size. It must not
	// be larger than half of `disk_capacity`. The default is 16 MiB.
	BufferPoolSize *uint64
}

func (r *FoyerHybridCacheOptions) Destroy() {
	FfiDestroyerString{}.Destroy(r.DiskPath)
	FfiDestroyerUint64{}.Destroy(r.MemoryCapacity)
	FfiDestroyerUint64{}.Destroy(r.DiskCapacity)
	FfiDestroyerFoyerWritePolicy{}.Destroy(r.WritePolicy)
	FfiDestroyerOptionalUint64{}.Destroy(r.Flushers)
	FfiDestroyerOptionalUint64{}.Destroy(r.BufferPoolSize)
}

type FfiConverterFoyerHybridCacheOptions struct{}

var FfiConverterFoyerHybridCacheOptionsINSTANCE = FfiConverterFoyerHybridCacheOptions{}

func (c FfiConverterFoyerHybridCacheOptions) Lift(rb RustBufferI) FoyerHybridCacheOptions {
	return LiftFromRustBuffer[FoyerHybridCacheOptions](c, rb)
}

func (c FfiConverterFoyerHybridCacheOptions) Read(reader io.Reader) FoyerHybridCacheOptions {
	return FoyerHybridCacheOptions{
		FfiConverterStringINSTANCE.Read(reader),
		FfiConverterUint64INSTANCE.Read(reader),
		FfiConverterUint64INSTANCE.Read(reader),
		FfiConverterFoyerWritePolicyINSTANCE.Read(reader),
		FfiConverterOptionalUint64INSTANCE.Read(reader),
		FfiConverterOptionalUint64INSTANCE.Read(reader),
	}
}

func (c FfiConverterFoyerHybridCacheOptions) Lower(value FoyerHybridCacheOptions) C.RustBuffer {
	return LowerIntoRustBuffer[FoyerHybridCacheOptions](c, value)
}

func (c FfiConverterFoyerHybridCacheOptions) LowerExternal(value FoyerHybridCacheOptions) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[FoyerHybridCacheOptions](c, value))
}

func (c FfiConverterFoyerHybridCacheOptions) Write(writer io.Writer, value FoyerHybridCacheOptions) {
	FfiConverterStringINSTANCE.Write(writer, value.DiskPath)
	FfiConverterUint64INSTANCE.Write(writer, value.MemoryCapacity)
	FfiConverterUint64INSTANCE.Write(writer, value.DiskCapacity)
	FfiConverterFoyerWritePolicyINSTANCE.Write(writer, value.WritePolicy)
	FfiConverterOptionalUint64INSTANCE.Write(writer, value.Flushers)
	FfiConverterOptionalUint64INSTANCE.Write(writer, value.BufferPoolSize)
}

type FfiDestroyerFoyerHybridCacheOptions struct{}

func (_ FfiDestroyerFoyerHybridCacheOptions) Destroy(value FoyerHybridCacheOptions) {
	value.Destroy()
}

// Garbage collector options for one age-thresholded directory.
type GarbageCollectorDirectoryOptions struct {
	// How often recurring garbage collection runs, in milliseconds.
	//
	// Ignored by [`crate::Admin::run_gc_once`], but preserved so the same option
	// shape matches SlateDB's core garbage collector configuration.
	IntervalMs *uint64
	// Minimum file age before it can be garbage collected, in milliseconds.
	MinAgeMs uint64
	// Whether to log files that would be deleted without deleting them.
	DryRun bool
}

func (r *GarbageCollectorDirectoryOptions) Destroy() {
	FfiDestroyerOptionalUint64{}.Destroy(r.IntervalMs)
	FfiDestroyerUint64{}.Destroy(r.MinAgeMs)
	FfiDestroyerBool{}.Destroy(r.DryRun)
}

type FfiConverterGarbageCollectorDirectoryOptions struct{}

var FfiConverterGarbageCollectorDirectoryOptionsINSTANCE = FfiConverterGarbageCollectorDirectoryOptions{}

func (c FfiConverterGarbageCollectorDirectoryOptions) Lift(rb RustBufferI) GarbageCollectorDirectoryOptions {
	return LiftFromRustBuffer[GarbageCollectorDirectoryOptions](c, rb)
}

func (c FfiConverterGarbageCollectorDirectoryOptions) Read(reader io.Reader) GarbageCollectorDirectoryOptions {
	return GarbageCollectorDirectoryOptions{
		FfiConverterOptionalUint64INSTANCE.Read(reader),
		FfiConverterUint64INSTANCE.Read(reader),
		FfiConverterBoolINSTANCE.Read(reader),
	}
}

func (c FfiConverterGarbageCollectorDirectoryOptions) Lower(value GarbageCollectorDirectoryOptions) C.RustBuffer {
	return LowerIntoRustBuffer[GarbageCollectorDirectoryOptions](c, value)
}

func (c FfiConverterGarbageCollectorDirectoryOptions) LowerExternal(value GarbageCollectorDirectoryOptions) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[GarbageCollectorDirectoryOptions](c, value))
}

func (c FfiConverterGarbageCollectorDirectoryOptions) Write(writer io.Writer, value GarbageCollectorDirectoryOptions) {
	FfiConverterOptionalUint64INSTANCE.Write(writer, value.IntervalMs)
	FfiConverterUint64INSTANCE.Write(writer, value.MinAgeMs)
	FfiConverterBoolINSTANCE.Write(writer, value.DryRun)
}

type FfiDestroyerGarbageCollectorDirectoryOptions struct{}

func (_ FfiDestroyerGarbageCollectorDirectoryOptions) Destroy(value GarbageCollectorDirectoryOptions) {
	value.Destroy()
}

// Options controlling which garbage collector tasks run.
type GarbageCollectorOptions struct {
	// Options for manifest files. `None` disables manifest garbage collection.
	ManifestOptions *GarbageCollectorDirectoryOptions
	// Options for WAL SST files. `None` disables WAL garbage collection.
	WalOptions *GarbageCollectorDirectoryOptions
	// Options for zero-byte WAL fence objects. `None` disables WAL fence garbage collection.
	WalFenceOptions *GarbageCollectorDirectoryOptions
	// Options for compacted SST files. `None` disables compacted SST garbage collection.
	CompactedOptions *GarbageCollectorDirectoryOptions
	// Options for compactor job state files. `None` disables compactions garbage collection.
	CompactionsOptions *GarbageCollectorDirectoryOptions
	// Options for detaching clone references. `None` disables detach garbage collection.
	DetachOptions *GarbageCollectorScheduleOptions
	// Whether GC should delete eligible manifest/compactions metadata without advancing boundary
	// files. This supports object stores without conditional overwrites (`If-Match`), but allows a
	// SlateDB client or compactor to begin updating a manifest or compactions file, stop making
	// progress (for example, because its process or host is suspended), then resume after GC's
	// `min_age`. It can then recreate a deleted metadata ID and incorrectly report its stale update
	// as successful. Set `min_age` longer than the maximum lifetime of a stale process, and use the
	// same setting for every GC operating on the database.
	DisableBoundaryFiles bool
	// Maximum number of wrapper-level retries for a single object-store
	// operation, on top of the `object_store` client's own HTTP retries.
	// `None` (default) retries transient errors indefinitely; `Some(n)` gives
	// up after `n` retries and surfaces the underlying error.
	ObjectStoreMaxRetries *uint32
}

func (r *GarbageCollectorOptions) Destroy() {
	FfiDestroyerOptionalGarbageCollectorDirectoryOptions{}.Destroy(r.ManifestOptions)
	FfiDestroyerOptionalGarbageCollectorDirectoryOptions{}.Destroy(r.WalOptions)
	FfiDestroyerOptionalGarbageCollectorDirectoryOptions{}.Destroy(r.WalFenceOptions)
	FfiDestroyerOptionalGarbageCollectorDirectoryOptions{}.Destroy(r.CompactedOptions)
	FfiDestroyerOptionalGarbageCollectorDirectoryOptions{}.Destroy(r.CompactionsOptions)
	FfiDestroyerOptionalGarbageCollectorScheduleOptions{}.Destroy(r.DetachOptions)
	FfiDestroyerBool{}.Destroy(r.DisableBoundaryFiles)
	FfiDestroyerOptionalUint32{}.Destroy(r.ObjectStoreMaxRetries)
}

type FfiConverterGarbageCollectorOptions struct{}

var FfiConverterGarbageCollectorOptionsINSTANCE = FfiConverterGarbageCollectorOptions{}

func (c FfiConverterGarbageCollectorOptions) Lift(rb RustBufferI) GarbageCollectorOptions {
	return LiftFromRustBuffer[GarbageCollectorOptions](c, rb)
}

func (c FfiConverterGarbageCollectorOptions) Read(reader io.Reader) GarbageCollectorOptions {
	return GarbageCollectorOptions{
		FfiConverterOptionalGarbageCollectorDirectoryOptionsINSTANCE.Read(reader),
		FfiConverterOptionalGarbageCollectorDirectoryOptionsINSTANCE.Read(reader),
		FfiConverterOptionalGarbageCollectorDirectoryOptionsINSTANCE.Read(reader),
		FfiConverterOptionalGarbageCollectorDirectoryOptionsINSTANCE.Read(reader),
		FfiConverterOptionalGarbageCollectorDirectoryOptionsINSTANCE.Read(reader),
		FfiConverterOptionalGarbageCollectorScheduleOptionsINSTANCE.Read(reader),
		FfiConverterBoolINSTANCE.Read(reader),
		FfiConverterOptionalUint32INSTANCE.Read(reader),
	}
}

func (c FfiConverterGarbageCollectorOptions) Lower(value GarbageCollectorOptions) C.RustBuffer {
	return LowerIntoRustBuffer[GarbageCollectorOptions](c, value)
}

func (c FfiConverterGarbageCollectorOptions) LowerExternal(value GarbageCollectorOptions) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[GarbageCollectorOptions](c, value))
}

func (c FfiConverterGarbageCollectorOptions) Write(writer io.Writer, value GarbageCollectorOptions) {
	FfiConverterOptionalGarbageCollectorDirectoryOptionsINSTANCE.Write(writer, value.ManifestOptions)
	FfiConverterOptionalGarbageCollectorDirectoryOptionsINSTANCE.Write(writer, value.WalOptions)
	FfiConverterOptionalGarbageCollectorDirectoryOptionsINSTANCE.Write(writer, value.WalFenceOptions)
	FfiConverterOptionalGarbageCollectorDirectoryOptionsINSTANCE.Write(writer, value.CompactedOptions)
	FfiConverterOptionalGarbageCollectorDirectoryOptionsINSTANCE.Write(writer, value.CompactionsOptions)
	FfiConverterOptionalGarbageCollectorScheduleOptionsINSTANCE.Write(writer, value.DetachOptions)
	FfiConverterBoolINSTANCE.Write(writer, value.DisableBoundaryFiles)
	FfiConverterOptionalUint32INSTANCE.Write(writer, value.ObjectStoreMaxRetries)
}

type FfiDestroyerGarbageCollectorOptions struct{}

func (_ FfiDestroyerGarbageCollectorOptions) Destroy(value GarbageCollectorOptions) {
	value.Destroy()
}

// Schedule options for a garbage collector task without a file-age threshold.
type GarbageCollectorScheduleOptions struct {
	// How often recurring garbage collection runs, in milliseconds.
	//
	// Ignored by [`crate::Admin::run_gc_once`].
	IntervalMs *uint64
}

func (r *GarbageCollectorScheduleOptions) Destroy() {
	FfiDestroyerOptionalUint64{}.Destroy(r.IntervalMs)
}

type FfiConverterGarbageCollectorScheduleOptions struct{}

var FfiConverterGarbageCollectorScheduleOptionsINSTANCE = FfiConverterGarbageCollectorScheduleOptions{}

func (c FfiConverterGarbageCollectorScheduleOptions) Lift(rb RustBufferI) GarbageCollectorScheduleOptions {
	return LiftFromRustBuffer[GarbageCollectorScheduleOptions](c, rb)
}

func (c FfiConverterGarbageCollectorScheduleOptions) Read(reader io.Reader) GarbageCollectorScheduleOptions {
	return GarbageCollectorScheduleOptions{
		FfiConverterOptionalUint64INSTANCE.Read(reader),
	}
}

func (c FfiConverterGarbageCollectorScheduleOptions) Lower(value GarbageCollectorScheduleOptions) C.RustBuffer {
	return LowerIntoRustBuffer[GarbageCollectorScheduleOptions](c, value)
}

func (c FfiConverterGarbageCollectorScheduleOptions) LowerExternal(value GarbageCollectorScheduleOptions) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[GarbageCollectorScheduleOptions](c, value))
}

func (c FfiConverterGarbageCollectorScheduleOptions) Write(writer io.Writer, value GarbageCollectorScheduleOptions) {
	FfiConverterOptionalUint64INSTANCE.Write(writer, value.IntervalMs)
}

type FfiDestroyerGarbageCollectorScheduleOptions struct{}

func (_ FfiDestroyerGarbageCollectorScheduleOptions) Destroy(value GarbageCollectorScheduleOptions) {
	value.Destroy()
}

// Histogram payload captured in a metric snapshot.
type HistogramMetricValue struct {
	// Total number of recorded observations.
	Count uint64
	// Sum of all observed values.
	Sum float64
	// Minimum observed value.
	Min float64
	// Maximum observed value.
	Max float64
	// Histogram bucket boundaries.
	Boundaries []float64
	// Number of observations in each bucket.
	BucketCounts []uint64
}

func (r *HistogramMetricValue) Destroy() {
	FfiDestroyerUint64{}.Destroy(r.Count)
	FfiDestroyerFloat64{}.Destroy(r.Sum)
	FfiDestroyerFloat64{}.Destroy(r.Min)
	FfiDestroyerFloat64{}.Destroy(r.Max)
	FfiDestroyerSequenceFloat64{}.Destroy(r.Boundaries)
	FfiDestroyerSequenceUint64{}.Destroy(r.BucketCounts)
}

type FfiConverterHistogramMetricValue struct{}

var FfiConverterHistogramMetricValueINSTANCE = FfiConverterHistogramMetricValue{}

func (c FfiConverterHistogramMetricValue) Lift(rb RustBufferI) HistogramMetricValue {
	return LiftFromRustBuffer[HistogramMetricValue](c, rb)
}

func (c FfiConverterHistogramMetricValue) Read(reader io.Reader) HistogramMetricValue {
	return HistogramMetricValue{
		FfiConverterUint64INSTANCE.Read(reader),
		FfiConverterFloat64INSTANCE.Read(reader),
		FfiConverterFloat64INSTANCE.Read(reader),
		FfiConverterFloat64INSTANCE.Read(reader),
		FfiConverterSequenceFloat64INSTANCE.Read(reader),
		FfiConverterSequenceUint64INSTANCE.Read(reader),
	}
}

func (c FfiConverterHistogramMetricValue) Lower(value HistogramMetricValue) C.RustBuffer {
	return LowerIntoRustBuffer[HistogramMetricValue](c, value)
}

func (c FfiConverterHistogramMetricValue) LowerExternal(value HistogramMetricValue) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[HistogramMetricValue](c, value))
}

func (c FfiConverterHistogramMetricValue) Write(writer io.Writer, value HistogramMetricValue) {
	FfiConverterUint64INSTANCE.Write(writer, value.Count)
	FfiConverterFloat64INSTANCE.Write(writer, value.Sum)
	FfiConverterFloat64INSTANCE.Write(writer, value.Min)
	FfiConverterFloat64INSTANCE.Write(writer, value.Max)
	FfiConverterSequenceFloat64INSTANCE.Write(writer, value.Boundaries)
	FfiConverterSequenceUint64INSTANCE.Write(writer, value.BucketCounts)
}

type FfiDestroyerHistogramMetricValue struct{}

func (_ FfiDestroyerHistogramMetricValue) Destroy(value HistogramMetricValue) {
	value.Destroy()
}

// Metadata for an object plus the domain identifier parsed from its path.
type IdentifiedObjectMetadata struct {
	// Parsed domain identifier for the object.
	Id uint64
	// Object-store metadata.
	Metadata ObjectMetadata
}

func (r *IdentifiedObjectMetadata) Destroy() {
	FfiDestroyerUint64{}.Destroy(r.Id)
	FfiDestroyerObjectMetadata{}.Destroy(r.Metadata)
}

type FfiConverterIdentifiedObjectMetadata struct{}

var FfiConverterIdentifiedObjectMetadataINSTANCE = FfiConverterIdentifiedObjectMetadata{}

func (c FfiConverterIdentifiedObjectMetadata) Lift(rb RustBufferI) IdentifiedObjectMetadata {
	return LiftFromRustBuffer[IdentifiedObjectMetadata](c, rb)
}

func (c FfiConverterIdentifiedObjectMetadata) Read(reader io.Reader) IdentifiedObjectMetadata {
	return IdentifiedObjectMetadata{
		FfiConverterUint64INSTANCE.Read(reader),
		FfiConverterObjectMetadataINSTANCE.Read(reader),
	}
}

func (c FfiConverterIdentifiedObjectMetadata) Lower(value IdentifiedObjectMetadata) C.RustBuffer {
	return LowerIntoRustBuffer[IdentifiedObjectMetadata](c, value)
}

func (c FfiConverterIdentifiedObjectMetadata) LowerExternal(value IdentifiedObjectMetadata) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[IdentifiedObjectMetadata](c, value))
}

func (c FfiConverterIdentifiedObjectMetadata) Write(writer io.Writer, value IdentifiedObjectMetadata) {
	FfiConverterUint64INSTANCE.Write(writer, value.Id)
	FfiConverterObjectMetadataINSTANCE.Write(writer, value.Metadata)
}

type FfiDestroyerIdentifiedObjectMetadata struct{}

func (_ FfiDestroyerIdentifiedObjectMetadata) Destroy(value IdentifiedObjectMetadata) {
	value.Destroy()
}

// A half-open or closed byte-key range used by scan APIs.
type KeyRange struct {
	// Inclusive or exclusive lower bound. `None` means unbounded.
	Start *[]byte
	// Whether `start` is inclusive when present.
	StartInclusive bool
	// Inclusive or exclusive upper bound. `None` means unbounded.
	End *[]byte
	// Whether `end` is inclusive when present.
	EndInclusive bool
}

func (r *KeyRange) Destroy() {
	FfiDestroyerOptionalBytes{}.Destroy(r.Start)
	FfiDestroyerBool{}.Destroy(r.StartInclusive)
	FfiDestroyerOptionalBytes{}.Destroy(r.End)
	FfiDestroyerBool{}.Destroy(r.EndInclusive)
}

type FfiConverterKeyRange struct{}

var FfiConverterKeyRangeINSTANCE = FfiConverterKeyRange{}

func (c FfiConverterKeyRange) Lift(rb RustBufferI) KeyRange {
	return LiftFromRustBuffer[KeyRange](c, rb)
}

func (c FfiConverterKeyRange) Read(reader io.Reader) KeyRange {
	return KeyRange{
		FfiConverterOptionalBytesINSTANCE.Read(reader),
		FfiConverterBoolINSTANCE.Read(reader),
		FfiConverterOptionalBytesINSTANCE.Read(reader),
		FfiConverterBoolINSTANCE.Read(reader),
	}
}

func (c FfiConverterKeyRange) Lower(value KeyRange) C.RustBuffer {
	return LowerIntoRustBuffer[KeyRange](c, value)
}

func (c FfiConverterKeyRange) LowerExternal(value KeyRange) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[KeyRange](c, value))
}

func (c FfiConverterKeyRange) Write(writer io.Writer, value KeyRange) {
	FfiConverterOptionalBytesINSTANCE.Write(writer, value.Start)
	FfiConverterBoolINSTANCE.Write(writer, value.StartInclusive)
	FfiConverterOptionalBytesINSTANCE.Write(writer, value.End)
	FfiConverterBoolINSTANCE.Write(writer, value.EndInclusive)
}

type FfiDestroyerKeyRange struct{}

func (_ FfiDestroyerKeyRange) Destroy(value KeyRange) {
	value.Destroy()
}

// A key/value pair together with the row version metadata that produced it.
type KeyValue struct {
	// Row key.
	Key []byte
	// Row value bytes.
	Value []byte
	// Sequence number of the row version.
	Seq uint64
	// Creation timestamp of the row version.
	CreateTs int64
	// Expiration timestamp, if the row has a TTL.
	ExpireTs *int64
}

func (r *KeyValue) Destroy() {
	FfiDestroyerBytes{}.Destroy(r.Key)
	FfiDestroyerBytes{}.Destroy(r.Value)
	FfiDestroyerUint64{}.Destroy(r.Seq)
	FfiDestroyerInt64{}.Destroy(r.CreateTs)
	FfiDestroyerOptionalInt64{}.Destroy(r.ExpireTs)
}

type FfiConverterKeyValue struct{}

var FfiConverterKeyValueINSTANCE = FfiConverterKeyValue{}

func (c FfiConverterKeyValue) Lift(rb RustBufferI) KeyValue {
	return LiftFromRustBuffer[KeyValue](c, rb)
}

func (c FfiConverterKeyValue) Read(reader io.Reader) KeyValue {
	return KeyValue{
		FfiConverterBytesINSTANCE.Read(reader),
		FfiConverterBytesINSTANCE.Read(reader),
		FfiConverterUint64INSTANCE.Read(reader),
		FfiConverterInt64INSTANCE.Read(reader),
		FfiConverterOptionalInt64INSTANCE.Read(reader),
	}
}

func (c FfiConverterKeyValue) Lower(value KeyValue) C.RustBuffer {
	return LowerIntoRustBuffer[KeyValue](c, value)
}

func (c FfiConverterKeyValue) LowerExternal(value KeyValue) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[KeyValue](c, value))
}

func (c FfiConverterKeyValue) Write(writer io.Writer, value KeyValue) {
	FfiConverterBytesINSTANCE.Write(writer, value.Key)
	FfiConverterBytesINSTANCE.Write(writer, value.Value)
	FfiConverterUint64INSTANCE.Write(writer, value.Seq)
	FfiConverterInt64INSTANCE.Write(writer, value.CreateTs)
	FfiConverterOptionalInt64INSTANCE.Write(writer, value.ExpireTs)
}

type FfiDestroyerKeyValue struct{}

func (_ FfiDestroyerKeyValue) Destroy(value KeyValue) {
	value.Destroy()
}

// A single log event forwarded to a foreign callback.
type LogRecord struct {
	// Event severity.
	Level LogLevel
	// Logging target or explicit `log.target` field.
	Target string
	// Rendered log message.
	Message string
	// Rust module path, when available.
	ModulePath *string
	// Source file path, when available.
	File *string
	// Source line number, when available.
	Line *uint32
}

func (r *LogRecord) Destroy() {
	FfiDestroyerLogLevel{}.Destroy(r.Level)
	FfiDestroyerString{}.Destroy(r.Target)
	FfiDestroyerString{}.Destroy(r.Message)
	FfiDestroyerOptionalString{}.Destroy(r.ModulePath)
	FfiDestroyerOptionalString{}.Destroy(r.File)
	FfiDestroyerOptionalUint32{}.Destroy(r.Line)
}

type FfiConverterLogRecord struct{}

var FfiConverterLogRecordINSTANCE = FfiConverterLogRecord{}

func (c FfiConverterLogRecord) Lift(rb RustBufferI) LogRecord {
	return LiftFromRustBuffer[LogRecord](c, rb)
}

func (c FfiConverterLogRecord) Read(reader io.Reader) LogRecord {
	return LogRecord{
		FfiConverterLogLevelINSTANCE.Read(reader),
		FfiConverterStringINSTANCE.Read(reader),
		FfiConverterStringINSTANCE.Read(reader),
		FfiConverterOptionalStringINSTANCE.Read(reader),
		FfiConverterOptionalStringINSTANCE.Read(reader),
		FfiConverterOptionalUint32INSTANCE.Read(reader),
	}
}

func (c FfiConverterLogRecord) Lower(value LogRecord) C.RustBuffer {
	return LowerIntoRustBuffer[LogRecord](c, value)
}

func (c FfiConverterLogRecord) LowerExternal(value LogRecord) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[LogRecord](c, value))
}

func (c FfiConverterLogRecord) Write(writer io.Writer, value LogRecord) {
	FfiConverterLogLevelINSTANCE.Write(writer, value.Level)
	FfiConverterStringINSTANCE.Write(writer, value.Target)
	FfiConverterStringINSTANCE.Write(writer, value.Message)
	FfiConverterOptionalStringINSTANCE.Write(writer, value.ModulePath)
	FfiConverterOptionalStringINSTANCE.Write(writer, value.File)
	FfiConverterOptionalUint32INSTANCE.Write(writer, value.Line)
}

type FfiDestroyerLogRecord struct{}

func (_ FfiDestroyerLogRecord) Destroy(value LogRecord) {
	value.Destroy()
}

// Options applied to a merge operation.
type MergeOptions struct {
	// TTL policy for the inserted merge operand.
	Ttl Ttl
}

func (r *MergeOptions) Destroy() {
	FfiDestroyerTtl{}.Destroy(r.Ttl)
}

type FfiConverterMergeOptions struct{}

var FfiConverterMergeOptionsINSTANCE = FfiConverterMergeOptions{}

func (c FfiConverterMergeOptions) Lift(rb RustBufferI) MergeOptions {
	return LiftFromRustBuffer[MergeOptions](c, rb)
}

func (c FfiConverterMergeOptions) Read(reader io.Reader) MergeOptions {
	return MergeOptions{
		FfiConverterTtlINSTANCE.Read(reader),
	}
}

func (c FfiConverterMergeOptions) Lower(value MergeOptions) C.RustBuffer {
	return LowerIntoRustBuffer[MergeOptions](c, value)
}

func (c FfiConverterMergeOptions) LowerExternal(value MergeOptions) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[MergeOptions](c, value))
}

func (c FfiConverterMergeOptions) Write(writer io.Writer, value MergeOptions) {
	FfiConverterTtlINSTANCE.Write(writer, value.Ttl)
}

type FfiDestroyerMergeOptions struct{}

func (_ FfiDestroyerMergeOptions) Destroy(value MergeOptions) {
	value.Destroy()
}

// One metric from a [`DefaultMetricsRecorder`] snapshot.
type Metric struct {
	// Dotted metric name.
	Name string
	// Canonical label set for the metric instance.
	Labels []MetricLabel
	// Human-readable description.
	Description string
	// Current metric value.
	Value MetricValue
}

func (r *Metric) Destroy() {
	FfiDestroyerString{}.Destroy(r.Name)
	FfiDestroyerSequenceMetricLabel{}.Destroy(r.Labels)
	FfiDestroyerString{}.Destroy(r.Description)
	FfiDestroyerMetricValue{}.Destroy(r.Value)
}

type FfiConverterMetric struct{}

var FfiConverterMetricINSTANCE = FfiConverterMetric{}

func (c FfiConverterMetric) Lift(rb RustBufferI) Metric {
	return LiftFromRustBuffer[Metric](c, rb)
}

func (c FfiConverterMetric) Read(reader io.Reader) Metric {
	return Metric{
		FfiConverterStringINSTANCE.Read(reader),
		FfiConverterSequenceMetricLabelINSTANCE.Read(reader),
		FfiConverterStringINSTANCE.Read(reader),
		FfiConverterMetricValueINSTANCE.Read(reader),
	}
}

func (c FfiConverterMetric) Lower(value Metric) C.RustBuffer {
	return LowerIntoRustBuffer[Metric](c, value)
}

func (c FfiConverterMetric) LowerExternal(value Metric) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[Metric](c, value))
}

func (c FfiConverterMetric) Write(writer io.Writer, value Metric) {
	FfiConverterStringINSTANCE.Write(writer, value.Name)
	FfiConverterSequenceMetricLabelINSTANCE.Write(writer, value.Labels)
	FfiConverterStringINSTANCE.Write(writer, value.Description)
	FfiConverterMetricValueINSTANCE.Write(writer, value.Value)
}

type FfiDestroyerMetric struct{}

func (_ FfiDestroyerMetric) Destroy(value Metric) {
	value.Destroy()
}

// Key-value label attached to a metric.
type MetricLabel struct {
	// Label key.
	Key string
	// Label value.
	Value string
}

func (r *MetricLabel) Destroy() {
	FfiDestroyerString{}.Destroy(r.Key)
	FfiDestroyerString{}.Destroy(r.Value)
}

type FfiConverterMetricLabel struct{}

var FfiConverterMetricLabelINSTANCE = FfiConverterMetricLabel{}

func (c FfiConverterMetricLabel) Lift(rb RustBufferI) MetricLabel {
	return LiftFromRustBuffer[MetricLabel](c, rb)
}

func (c FfiConverterMetricLabel) Read(reader io.Reader) MetricLabel {
	return MetricLabel{
		FfiConverterStringINSTANCE.Read(reader),
		FfiConverterStringINSTANCE.Read(reader),
	}
}

func (c FfiConverterMetricLabel) Lower(value MetricLabel) C.RustBuffer {
	return LowerIntoRustBuffer[MetricLabel](c, value)
}

func (c FfiConverterMetricLabel) LowerExternal(value MetricLabel) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[MetricLabel](c, value))
}

func (c FfiConverterMetricLabel) Write(writer io.Writer, value MetricLabel) {
	FfiConverterStringINSTANCE.Write(writer, value.Key)
	FfiConverterStringINSTANCE.Write(writer, value.Value)
}

type FfiDestroyerMetricLabel struct{}

func (_ FfiDestroyerMetricLabel) Destroy(value MetricLabel) {
	value.Destroy()
}

// Options for configuring Moka DB cache.
type MokaCacheOptions struct {
	MaxCapacity uint64
	TimeToLive  *uint64
	TimeToIdle  *uint64
}

func (r *MokaCacheOptions) Destroy() {
	FfiDestroyerUint64{}.Destroy(r.MaxCapacity)
	FfiDestroyerOptionalUint64{}.Destroy(r.TimeToLive)
	FfiDestroyerOptionalUint64{}.Destroy(r.TimeToIdle)
}

type FfiConverterMokaCacheOptions struct{}

var FfiConverterMokaCacheOptionsINSTANCE = FfiConverterMokaCacheOptions{}

func (c FfiConverterMokaCacheOptions) Lift(rb RustBufferI) MokaCacheOptions {
	return LiftFromRustBuffer[MokaCacheOptions](c, rb)
}

func (c FfiConverterMokaCacheOptions) Read(reader io.Reader) MokaCacheOptions {
	return MokaCacheOptions{
		FfiConverterUint64INSTANCE.Read(reader),
		FfiConverterOptionalUint64INSTANCE.Read(reader),
		FfiConverterOptionalUint64INSTANCE.Read(reader),
	}
}

func (c FfiConverterMokaCacheOptions) Lower(value MokaCacheOptions) C.RustBuffer {
	return LowerIntoRustBuffer[MokaCacheOptions](c, value)
}

func (c FfiConverterMokaCacheOptions) LowerExternal(value MokaCacheOptions) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[MokaCacheOptions](c, value))
}

func (c FfiConverterMokaCacheOptions) Write(writer io.Writer, value MokaCacheOptions) {
	FfiConverterUint64INSTANCE.Write(writer, value.MaxCapacity)
	FfiConverterOptionalUint64INSTANCE.Write(writer, value.TimeToLive)
	FfiConverterOptionalUint64INSTANCE.Write(writer, value.TimeToIdle)
}

type FfiDestroyerMokaCacheOptions struct{}

func (_ FfiDestroyerMokaCacheOptions) Destroy(value MokaCacheOptions) {
	value.Destroy()
}

// Metadata describing an object in object storage.
type ObjectMetadata struct {
	// Last-modified timestamp seconds component.
	LastModifiedSeconds int64
	// Last-modified timestamp nanoseconds component.
	LastModifiedNanos uint32
	// Object size in bytes.
	Size uint64
	// Object-store location.
	Location string
	// The object's ETag, when the object store provides one.
	ETag *string
	// The object version, when the object store provides one.
	Version *string
}

func (r *ObjectMetadata) Destroy() {
	FfiDestroyerInt64{}.Destroy(r.LastModifiedSeconds)
	FfiDestroyerUint32{}.Destroy(r.LastModifiedNanos)
	FfiDestroyerUint64{}.Destroy(r.Size)
	FfiDestroyerString{}.Destroy(r.Location)
	FfiDestroyerOptionalString{}.Destroy(r.ETag)
	FfiDestroyerOptionalString{}.Destroy(r.Version)
}

type FfiConverterObjectMetadata struct{}

var FfiConverterObjectMetadataINSTANCE = FfiConverterObjectMetadata{}

func (c FfiConverterObjectMetadata) Lift(rb RustBufferI) ObjectMetadata {
	return LiftFromRustBuffer[ObjectMetadata](c, rb)
}

func (c FfiConverterObjectMetadata) Read(reader io.Reader) ObjectMetadata {
	return ObjectMetadata{
		FfiConverterInt64INSTANCE.Read(reader),
		FfiConverterUint32INSTANCE.Read(reader),
		FfiConverterUint64INSTANCE.Read(reader),
		FfiConverterStringINSTANCE.Read(reader),
		FfiConverterOptionalStringINSTANCE.Read(reader),
		FfiConverterOptionalStringINSTANCE.Read(reader),
	}
}

func (c FfiConverterObjectMetadata) Lower(value ObjectMetadata) C.RustBuffer {
	return LowerIntoRustBuffer[ObjectMetadata](c, value)
}

func (c FfiConverterObjectMetadata) LowerExternal(value ObjectMetadata) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[ObjectMetadata](c, value))
}

func (c FfiConverterObjectMetadata) Write(writer io.Writer, value ObjectMetadata) {
	FfiConverterInt64INSTANCE.Write(writer, value.LastModifiedSeconds)
	FfiConverterUint32INSTANCE.Write(writer, value.LastModifiedNanos)
	FfiConverterUint64INSTANCE.Write(writer, value.Size)
	FfiConverterStringINSTANCE.Write(writer, value.Location)
	FfiConverterOptionalStringINSTANCE.Write(writer, value.ETag)
	FfiConverterOptionalStringINSTANCE.Write(writer, value.Version)
}

type FfiDestroyerObjectMetadata struct{}

func (_ FfiDestroyerObjectMetadata) Destroy(value ObjectMetadata) {
	value.Destroy()
}

// Options applied to a put operation.
type PutOptions struct {
	// TTL policy for the inserted value.
	Ttl Ttl
}

func (r *PutOptions) Destroy() {
	FfiDestroyerTtl{}.Destroy(r.Ttl)
}

type FfiConverterPutOptions struct{}

var FfiConverterPutOptionsINSTANCE = FfiConverterPutOptions{}

func (c FfiConverterPutOptions) Lift(rb RustBufferI) PutOptions {
	return LiftFromRustBuffer[PutOptions](c, rb)
}

func (c FfiConverterPutOptions) Read(reader io.Reader) PutOptions {
	return PutOptions{
		FfiConverterTtlINSTANCE.Read(reader),
	}
}

func (c FfiConverterPutOptions) Lower(value PutOptions) C.RustBuffer {
	return LowerIntoRustBuffer[PutOptions](c, value)
}

func (c FfiConverterPutOptions) LowerExternal(value PutOptions) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[PutOptions](c, value))
}

func (c FfiConverterPutOptions) Write(writer io.Writer, value PutOptions) {
	FfiConverterTtlINSTANCE.Write(writer, value.Ttl)
}

type FfiDestroyerPutOptions struct{}

func (_ FfiDestroyerPutOptions) Destroy(value PutOptions) {
	value.Destroy()
}

// Options that control a point read.
type ReadOptions struct {
	// Minimum durability level a returned row must satisfy.
	DurabilityFilter DurabilityLevel
	// Whether uncommitted dirty data may be returned.
	Dirty bool
	// Whether fetched data blocks should be inserted into the block cache.
	// SST metadata is cached independently.
	CacheBlocks bool
	// How many SSTs or sorted runs a lookup reads at the same time once the
	// key is not in the newest one. 1 reads them one after another; higher
	// values lower latency at the cost of extra reads on a hit. 0 is treated
	// as 1.
	MaxConcurrentSources uint32
	// Optional context forwarded to custom filter policies; ignored by
	// built-in filters.
	FilterContext *FilterContext
	// Optional caller-supplied tracing settings.
	TracingOptions *TracingOptions
}

func (r *ReadOptions) Destroy() {
	FfiDestroyerDurabilityLevel{}.Destroy(r.DurabilityFilter)
	FfiDestroyerBool{}.Destroy(r.Dirty)
	FfiDestroyerBool{}.Destroy(r.CacheBlocks)
	FfiDestroyerUint32{}.Destroy(r.MaxConcurrentSources)
	FfiDestroyerOptionalFilterContext{}.Destroy(r.FilterContext)
	FfiDestroyerOptionalTracingOptions{}.Destroy(r.TracingOptions)
}

type FfiConverterReadOptions struct{}

var FfiConverterReadOptionsINSTANCE = FfiConverterReadOptions{}

func (c FfiConverterReadOptions) Lift(rb RustBufferI) ReadOptions {
	return LiftFromRustBuffer[ReadOptions](c, rb)
}

func (c FfiConverterReadOptions) Read(reader io.Reader) ReadOptions {
	return ReadOptions{
		FfiConverterDurabilityLevelINSTANCE.Read(reader),
		FfiConverterBoolINSTANCE.Read(reader),
		FfiConverterBoolINSTANCE.Read(reader),
		FfiConverterUint32INSTANCE.Read(reader),
		FfiConverterOptionalFilterContextINSTANCE.Read(reader),
		FfiConverterOptionalTracingOptionsINSTANCE.Read(reader),
	}
}

func (c FfiConverterReadOptions) Lower(value ReadOptions) C.RustBuffer {
	return LowerIntoRustBuffer[ReadOptions](c, value)
}

func (c FfiConverterReadOptions) LowerExternal(value ReadOptions) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[ReadOptions](c, value))
}

func (c FfiConverterReadOptions) Write(writer io.Writer, value ReadOptions) {
	FfiConverterDurabilityLevelINSTANCE.Write(writer, value.DurabilityFilter)
	FfiConverterBoolINSTANCE.Write(writer, value.Dirty)
	FfiConverterBoolINSTANCE.Write(writer, value.CacheBlocks)
	FfiConverterUint32INSTANCE.Write(writer, value.MaxConcurrentSources)
	FfiConverterOptionalFilterContextINSTANCE.Write(writer, value.FilterContext)
	FfiConverterOptionalTracingOptionsINSTANCE.Write(writer, value.TracingOptions)
}

type FfiDestroyerReadOptions struct{}

func (_ FfiDestroyerReadOptions) Destroy(value ReadOptions) {
	value.Destroy()
}

// Options for opening a [`crate::DbReader`].
type ReaderOptions struct {
	// How often the reader polls for new manifests and WAL data, in milliseconds.
	ManifestPollIntervalMs uint64
	// Lifetime of an internally managed checkpoint, in milliseconds.
	CheckpointLifetimeMs uint64
	// Maximum size of one in-memory table used while replaying WAL data.
	MaxMemtableBytes uint64
	// Whether WAL replay should be skipped entirely.
	SkipWalReplay bool
	// Maximum number of wrapper-level retries for a single object-store
	// operation, on top of the `object_store` client's own HTTP retries.
	// `None` (default) retries transient errors indefinitely; `Some(n)` gives
	// up after `n` retries and surfaces the underlying error.
	ObjectStoreMaxRetries *uint32
}

func (r *ReaderOptions) Destroy() {
	FfiDestroyerUint64{}.Destroy(r.ManifestPollIntervalMs)
	FfiDestroyerUint64{}.Destroy(r.CheckpointLifetimeMs)
	FfiDestroyerUint64{}.Destroy(r.MaxMemtableBytes)
	FfiDestroyerBool{}.Destroy(r.SkipWalReplay)
	FfiDestroyerOptionalUint32{}.Destroy(r.ObjectStoreMaxRetries)
}

type FfiConverterReaderOptions struct{}

var FfiConverterReaderOptionsINSTANCE = FfiConverterReaderOptions{}

func (c FfiConverterReaderOptions) Lift(rb RustBufferI) ReaderOptions {
	return LiftFromRustBuffer[ReaderOptions](c, rb)
}

func (c FfiConverterReaderOptions) Read(reader io.Reader) ReaderOptions {
	return ReaderOptions{
		FfiConverterUint64INSTANCE.Read(reader),
		FfiConverterUint64INSTANCE.Read(reader),
		FfiConverterUint64INSTANCE.Read(reader),
		FfiConverterBoolINSTANCE.Read(reader),
		FfiConverterOptionalUint32INSTANCE.Read(reader),
	}
}

func (c FfiConverterReaderOptions) Lower(value ReaderOptions) C.RustBuffer {
	return LowerIntoRustBuffer[ReaderOptions](c, value)
}

func (c FfiConverterReaderOptions) LowerExternal(value ReaderOptions) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[ReaderOptions](c, value))
}

func (c FfiConverterReaderOptions) Write(writer io.Writer, value ReaderOptions) {
	FfiConverterUint64INSTANCE.Write(writer, value.ManifestPollIntervalMs)
	FfiConverterUint64INSTANCE.Write(writer, value.CheckpointLifetimeMs)
	FfiConverterUint64INSTANCE.Write(writer, value.MaxMemtableBytes)
	FfiConverterBoolINSTANCE.Write(writer, value.SkipWalReplay)
	FfiConverterOptionalUint32INSTANCE.Write(writer, value.ObjectStoreMaxRetries)
}

type FfiDestroyerReaderOptions struct{}

func (_ FfiDestroyerReaderOptions) Destroy(value ReaderOptions) {
	value.Destroy()
}

// A raw row entry returned from WAL inspection.
type RowEntry struct {
	// Encoded row kind.
	Kind RowEntryKind
	// Row key.
	Key []byte
	// Row value for value and merge entries. `None` for tombstones.
	Value *[]byte
	// Sequence number of the entry.
	Seq uint64
	// Creation timestamp if present in the WAL entry.
	CreateTs *int64
	// Expiration timestamp if present in the WAL entry.
	ExpireTs *int64
}

func (r *RowEntry) Destroy() {
	FfiDestroyerRowEntryKind{}.Destroy(r.Kind)
	FfiDestroyerBytes{}.Destroy(r.Key)
	FfiDestroyerOptionalBytes{}.Destroy(r.Value)
	FfiDestroyerUint64{}.Destroy(r.Seq)
	FfiDestroyerOptionalInt64{}.Destroy(r.CreateTs)
	FfiDestroyerOptionalInt64{}.Destroy(r.ExpireTs)
}

type FfiConverterRowEntry struct{}

var FfiConverterRowEntryINSTANCE = FfiConverterRowEntry{}

func (c FfiConverterRowEntry) Lift(rb RustBufferI) RowEntry {
	return LiftFromRustBuffer[RowEntry](c, rb)
}

func (c FfiConverterRowEntry) Read(reader io.Reader) RowEntry {
	return RowEntry{
		FfiConverterRowEntryKindINSTANCE.Read(reader),
		FfiConverterBytesINSTANCE.Read(reader),
		FfiConverterOptionalBytesINSTANCE.Read(reader),
		FfiConverterUint64INSTANCE.Read(reader),
		FfiConverterOptionalInt64INSTANCE.Read(reader),
		FfiConverterOptionalInt64INSTANCE.Read(reader),
	}
}

func (c FfiConverterRowEntry) Lower(value RowEntry) C.RustBuffer {
	return LowerIntoRustBuffer[RowEntry](c, value)
}

func (c FfiConverterRowEntry) LowerExternal(value RowEntry) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[RowEntry](c, value))
}

func (c FfiConverterRowEntry) Write(writer io.Writer, value RowEntry) {
	FfiConverterRowEntryKindINSTANCE.Write(writer, value.Kind)
	FfiConverterBytesINSTANCE.Write(writer, value.Key)
	FfiConverterOptionalBytesINSTANCE.Write(writer, value.Value)
	FfiConverterUint64INSTANCE.Write(writer, value.Seq)
	FfiConverterOptionalInt64INSTANCE.Write(writer, value.CreateTs)
	FfiConverterOptionalInt64INSTANCE.Write(writer, value.ExpireTs)
}

type FfiDestroyerRowEntry struct{}

func (_ FfiDestroyerRowEntry) Destroy(value RowEntry) {
	value.Destroy()
}

// Options that control range scans and prefix scans.
type ScanOptions struct {
	// Minimum durability level a returned row must satisfy.
	DurabilityFilter DurabilityLevel
	// Whether uncommitted dirty data may be returned.
	Dirty bool
	// Number of bytes to read ahead while scanning.
	ReadAheadBytes uint64
	// Whether fetched data blocks should be inserted into the block cache.
	// SST metadata is cached independently.
	CacheBlocks bool
	// Maximum number of concurrent fetch tasks used by the scan.
	MaxFetchTasks uint64
	// The iteration order for the scan. Defaults to ascending when not set.
	Order *IterationOrder
	// Optional context forwarded to custom filter policies; ignored by
	// built-in filters. Only consulted for prefix scans.
	FilterContext *FilterContext
	// Optional caller-supplied tracing settings.
	TracingOptions *TracingOptions
}

func (r *ScanOptions) Destroy() {
	FfiDestroyerDurabilityLevel{}.Destroy(r.DurabilityFilter)
	FfiDestroyerBool{}.Destroy(r.Dirty)
	FfiDestroyerUint64{}.Destroy(r.ReadAheadBytes)
	FfiDestroyerBool{}.Destroy(r.CacheBlocks)
	FfiDestroyerUint64{}.Destroy(r.MaxFetchTasks)
	FfiDestroyerOptionalIterationOrder{}.Destroy(r.Order)
	FfiDestroyerOptionalFilterContext{}.Destroy(r.FilterContext)
	FfiDestroyerOptionalTracingOptions{}.Destroy(r.TracingOptions)
}

type FfiConverterScanOptions struct{}

var FfiConverterScanOptionsINSTANCE = FfiConverterScanOptions{}

func (c FfiConverterScanOptions) Lift(rb RustBufferI) ScanOptions {
	return LiftFromRustBuffer[ScanOptions](c, rb)
}

func (c FfiConverterScanOptions) Read(reader io.Reader) ScanOptions {
	return ScanOptions{
		FfiConverterDurabilityLevelINSTANCE.Read(reader),
		FfiConverterBoolINSTANCE.Read(reader),
		FfiConverterUint64INSTANCE.Read(reader),
		FfiConverterBoolINSTANCE.Read(reader),
		FfiConverterUint64INSTANCE.Read(reader),
		FfiConverterOptionalIterationOrderINSTANCE.Read(reader),
		FfiConverterOptionalFilterContextINSTANCE.Read(reader),
		FfiConverterOptionalTracingOptionsINSTANCE.Read(reader),
	}
}

func (c FfiConverterScanOptions) Lower(value ScanOptions) C.RustBuffer {
	return LowerIntoRustBuffer[ScanOptions](c, value)
}

func (c FfiConverterScanOptions) LowerExternal(value ScanOptions) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[ScanOptions](c, value))
}

func (c FfiConverterScanOptions) Write(writer io.Writer, value ScanOptions) {
	FfiConverterDurabilityLevelINSTANCE.Write(writer, value.DurabilityFilter)
	FfiConverterBoolINSTANCE.Write(writer, value.Dirty)
	FfiConverterUint64INSTANCE.Write(writer, value.ReadAheadBytes)
	FfiConverterBoolINSTANCE.Write(writer, value.CacheBlocks)
	FfiConverterUint64INSTANCE.Write(writer, value.MaxFetchTasks)
	FfiConverterOptionalIterationOrderINSTANCE.Write(writer, value.Order)
	FfiConverterOptionalFilterContextINSTANCE.Write(writer, value.FilterContext)
	FfiConverterOptionalTracingOptionsINSTANCE.Write(writer, value.TracingOptions)
}

type FfiDestroyerScanOptions struct{}

func (_ FfiDestroyerScanOptions) Destroy(value ScanOptions) {
	value.Destroy()
}

// Per-segment LSM state (RFC-0024). Each named segment carries its own L0
// SSTs and sorted runs, compacted and retired independently of the root tree.
type Segment struct {
	// Segment prefix.
	Prefix []byte
	// Last compacted L0 SST view ID for this segment, if any.
	LastCompactedL0SstViewId *string
	// Current L0 SST views in this segment.
	L0 []SsTableView
	// Current compacted sorted runs in this segment.
	Compacted []SortedRun
}

func (r *Segment) Destroy() {
	FfiDestroyerBytes{}.Destroy(r.Prefix)
	FfiDestroyerOptionalString{}.Destroy(r.LastCompactedL0SstViewId)
	FfiDestroyerSequenceSsTableView{}.Destroy(r.L0)
	FfiDestroyerSequenceSortedRun{}.Destroy(r.Compacted)
}

type FfiConverterSegment struct{}

var FfiConverterSegmentINSTANCE = FfiConverterSegment{}

func (c FfiConverterSegment) Lift(rb RustBufferI) Segment {
	return LiftFromRustBuffer[Segment](c, rb)
}

func (c FfiConverterSegment) Read(reader io.Reader) Segment {
	return Segment{
		FfiConverterBytesINSTANCE.Read(reader),
		FfiConverterOptionalStringINSTANCE.Read(reader),
		FfiConverterSequenceSsTableViewINSTANCE.Read(reader),
		FfiConverterSequenceSortedRunINSTANCE.Read(reader),
	}
}

func (c FfiConverterSegment) Lower(value Segment) C.RustBuffer {
	return LowerIntoRustBuffer[Segment](c, value)
}

func (c FfiConverterSegment) LowerExternal(value Segment) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[Segment](c, value))
}

func (c FfiConverterSegment) Write(writer io.Writer, value Segment) {
	FfiConverterBytesINSTANCE.Write(writer, value.Prefix)
	FfiConverterOptionalStringINSTANCE.Write(writer, value.LastCompactedL0SstViewId)
	FfiConverterSequenceSsTableViewINSTANCE.Write(writer, value.L0)
	FfiConverterSequenceSortedRunINSTANCE.Write(writer, value.Compacted)
}

type FfiDestroyerSegment struct{}

func (_ FfiDestroyerSegment) Destroy(value Segment) {
	value.Destroy()
}

// A segment (RFC-0024), identified by the key prefix it owns; the segment
// spans the key interval `[prefix, prefix++)`.
type SegmentPrefix struct {
	// The key prefix owned by the segment.
	Prefix []byte
}

func (r *SegmentPrefix) Destroy() {
	FfiDestroyerBytes{}.Destroy(r.Prefix)
}

type FfiConverterSegmentPrefix struct{}

var FfiConverterSegmentPrefixINSTANCE = FfiConverterSegmentPrefix{}

func (c FfiConverterSegmentPrefix) Lift(rb RustBufferI) SegmentPrefix {
	return LiftFromRustBuffer[SegmentPrefix](c, rb)
}

func (c FfiConverterSegmentPrefix) Read(reader io.Reader) SegmentPrefix {
	return SegmentPrefix{
		FfiConverterBytesINSTANCE.Read(reader),
	}
}

func (c FfiConverterSegmentPrefix) Lower(value SegmentPrefix) C.RustBuffer {
	return LowerIntoRustBuffer[SegmentPrefix](c, value)
}

func (c FfiConverterSegmentPrefix) LowerExternal(value SegmentPrefix) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[SegmentPrefix](c, value))
}

func (c FfiConverterSegmentPrefix) Write(writer io.Writer, value SegmentPrefix) {
	FfiConverterBytesINSTANCE.Write(writer, value.Prefix)
}

type FfiDestroyerSegmentPrefix struct{}

func (_ FfiDestroyerSegmentPrefix) Destroy(value SegmentPrefix) {
	value.Destroy()
}

// Options controlling how the native SlateDB WAL reader fetches WAL SSTs.
type SlateDbWalReaderOptions struct {
	// Shared soft limit on bytes buffered across WAL SSTs.
	MaxBufferedBytes uint64
	// Shared limit on concurrent WAL SST fetch tasks.
	MaxFetchTasks uint64
	// Target number of bytes in each WAL SST fetch.
	ReadAheadBytes uint64
}

func (r *SlateDbWalReaderOptions) Destroy() {
	FfiDestroyerUint64{}.Destroy(r.MaxBufferedBytes)
	FfiDestroyerUint64{}.Destroy(r.MaxFetchTasks)
	FfiDestroyerUint64{}.Destroy(r.ReadAheadBytes)
}

type FfiConverterSlateDbWalReaderOptions struct{}

var FfiConverterSlateDbWalReaderOptionsINSTANCE = FfiConverterSlateDbWalReaderOptions{}

func (c FfiConverterSlateDbWalReaderOptions) Lift(rb RustBufferI) SlateDbWalReaderOptions {
	return LiftFromRustBuffer[SlateDbWalReaderOptions](c, rb)
}

func (c FfiConverterSlateDbWalReaderOptions) Read(reader io.Reader) SlateDbWalReaderOptions {
	return SlateDbWalReaderOptions{
		FfiConverterUint64INSTANCE.Read(reader),
		FfiConverterUint64INSTANCE.Read(reader),
		FfiConverterUint64INSTANCE.Read(reader),
	}
}

func (c FfiConverterSlateDbWalReaderOptions) Lower(value SlateDbWalReaderOptions) C.RustBuffer {
	return LowerIntoRustBuffer[SlateDbWalReaderOptions](c, value)
}

func (c FfiConverterSlateDbWalReaderOptions) LowerExternal(value SlateDbWalReaderOptions) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[SlateDbWalReaderOptions](c, value))
}

func (c FfiConverterSlateDbWalReaderOptions) Write(writer io.Writer, value SlateDbWalReaderOptions) {
	FfiConverterUint64INSTANCE.Write(writer, value.MaxBufferedBytes)
	FfiConverterUint64INSTANCE.Write(writer, value.MaxFetchTasks)
	FfiConverterUint64INSTANCE.Write(writer, value.ReadAheadBytes)
}

type FfiDestroyerSlateDbWalReaderOptions struct{}

func (_ FfiDestroyerSlateDbWalReaderOptions) Destroy(value SlateDbWalReaderOptions) {
	value.Destroy()
}

// A sorted run made up of one or more SST views.
type SortedRun struct {
	// Sorted run ID.
	Id uint32
	// SST views in this run.
	SstViews []SsTableView
	// Estimated total size in bytes.
	EstimatedSizeBytes uint64
}

func (r *SortedRun) Destroy() {
	FfiDestroyerUint32{}.Destroy(r.Id)
	FfiDestroyerSequenceSsTableView{}.Destroy(r.SstViews)
	FfiDestroyerUint64{}.Destroy(r.EstimatedSizeBytes)
}

type FfiConverterSortedRun struct{}

var FfiConverterSortedRunINSTANCE = FfiConverterSortedRun{}

func (c FfiConverterSortedRun) Lift(rb RustBufferI) SortedRun {
	return LiftFromRustBuffer[SortedRun](c, rb)
}

func (c FfiConverterSortedRun) Read(reader io.Reader) SortedRun {
	return SortedRun{
		FfiConverterUint32INSTANCE.Read(reader),
		FfiConverterSequenceSsTableViewINSTANCE.Read(reader),
		FfiConverterUint64INSTANCE.Read(reader),
	}
}

func (c FfiConverterSortedRun) Lower(value SortedRun) C.RustBuffer {
	return LowerIntoRustBuffer[SortedRun](c, value)
}

func (c FfiConverterSortedRun) LowerExternal(value SortedRun) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[SortedRun](c, value))
}

func (c FfiConverterSortedRun) Write(writer io.Writer, value SortedRun) {
	FfiConverterUint32INSTANCE.Write(writer, value.Id)
	FfiConverterSequenceSsTableViewINSTANCE.Write(writer, value.SstViews)
	FfiConverterUint64INSTANCE.Write(writer, value.EstimatedSizeBytes)
}

type FfiDestroyerSortedRun struct{}

func (_ FfiDestroyerSortedRun) Destroy(value SortedRun) {
	value.Destroy()
}

// A handle to a physical SSTable.
type SsTableHandle struct {
	// SST ID.
	Id SsTableId
	// SST metadata.
	Info SsTableInfo
	// Estimated on-disk size in bytes.
	EstimatedSizeBytes uint64
}

func (r *SsTableHandle) Destroy() {
	FfiDestroyerSsTableId{}.Destroy(r.Id)
	FfiDestroyerSsTableInfo{}.Destroy(r.Info)
	FfiDestroyerUint64{}.Destroy(r.EstimatedSizeBytes)
}

type FfiConverterSsTableHandle struct{}

var FfiConverterSsTableHandleINSTANCE = FfiConverterSsTableHandle{}

func (c FfiConverterSsTableHandle) Lift(rb RustBufferI) SsTableHandle {
	return LiftFromRustBuffer[SsTableHandle](c, rb)
}

func (c FfiConverterSsTableHandle) Read(reader io.Reader) SsTableHandle {
	return SsTableHandle{
		FfiConverterSsTableIdINSTANCE.Read(reader),
		FfiConverterSsTableInfoINSTANCE.Read(reader),
		FfiConverterUint64INSTANCE.Read(reader),
	}
}

func (c FfiConverterSsTableHandle) Lower(value SsTableHandle) C.RustBuffer {
	return LowerIntoRustBuffer[SsTableHandle](c, value)
}

func (c FfiConverterSsTableHandle) LowerExternal(value SsTableHandle) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[SsTableHandle](c, value))
}

func (c FfiConverterSsTableHandle) Write(writer io.Writer, value SsTableHandle) {
	FfiConverterSsTableIdINSTANCE.Write(writer, value.Id)
	FfiConverterSsTableInfoINSTANCE.Write(writer, value.Info)
	FfiConverterUint64INSTANCE.Write(writer, value.EstimatedSizeBytes)
}

type FfiDestroyerSsTableHandle struct{}

func (_ FfiDestroyerSsTableHandle) Destroy(value SsTableHandle) {
	value.Destroy()
}

// Compacted SSTable identifier.
type SsTableId struct {
	// SST ULID string.
	Value string
}

func (r *SsTableId) Destroy() {
	FfiDestroyerString{}.Destroy(r.Value)
}

type FfiConverterSsTableId struct{}

var FfiConverterSsTableIdINSTANCE = FfiConverterSsTableId{}

func (c FfiConverterSsTableId) Lift(rb RustBufferI) SsTableId {
	return LiftFromRustBuffer[SsTableId](c, rb)
}

func (c FfiConverterSsTableId) Read(reader io.Reader) SsTableId {
	return SsTableId{
		FfiConverterStringINSTANCE.Read(reader),
	}
}

func (c FfiConverterSsTableId) Lower(value SsTableId) C.RustBuffer {
	return LowerIntoRustBuffer[SsTableId](c, value)
}

func (c FfiConverterSsTableId) LowerExternal(value SsTableId) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[SsTableId](c, value))
}

func (c FfiConverterSsTableId) Write(writer io.Writer, value SsTableId) {
	FfiConverterStringINSTANCE.Write(writer, value.Value)
}

type FfiDestroyerSsTableId struct{}

func (_ FfiDestroyerSsTableId) Destroy(value SsTableId) {
	value.Destroy()
}

// SSTable metadata.
type SsTableInfo struct {
	// First entry in the SSTable, if any.
	FirstEntry *[]byte
	// Last entry in the SSTable, if any.
	LastEntry *[]byte
	// Index block offset in bytes.
	IndexOffset uint64
	// Index block length in bytes.
	IndexLen uint64
	// Filter block offset in bytes.
	FilterOffset uint64
	// Filter block length in bytes.
	FilterLen uint64
	// Compression codec, if any.
	CompressionCodec *CompressionCodec
	// Physical SSTable type.
	SstType SstType
	// Stats block offset in bytes.
	StatsOffset uint64
	// Stats block length in bytes.
	StatsLen uint64
	// Filter block format.
	FilterFormat FilterFormat
}

func (r *SsTableInfo) Destroy() {
	FfiDestroyerOptionalBytes{}.Destroy(r.FirstEntry)
	FfiDestroyerOptionalBytes{}.Destroy(r.LastEntry)
	FfiDestroyerUint64{}.Destroy(r.IndexOffset)
	FfiDestroyerUint64{}.Destroy(r.IndexLen)
	FfiDestroyerUint64{}.Destroy(r.FilterOffset)
	FfiDestroyerUint64{}.Destroy(r.FilterLen)
	FfiDestroyerOptionalCompressionCodec{}.Destroy(r.CompressionCodec)
	FfiDestroyerSstType{}.Destroy(r.SstType)
	FfiDestroyerUint64{}.Destroy(r.StatsOffset)
	FfiDestroyerUint64{}.Destroy(r.StatsLen)
	FfiDestroyerFilterFormat{}.Destroy(r.FilterFormat)
}

type FfiConverterSsTableInfo struct{}

var FfiConverterSsTableInfoINSTANCE = FfiConverterSsTableInfo{}

func (c FfiConverterSsTableInfo) Lift(rb RustBufferI) SsTableInfo {
	return LiftFromRustBuffer[SsTableInfo](c, rb)
}

func (c FfiConverterSsTableInfo) Read(reader io.Reader) SsTableInfo {
	return SsTableInfo{
		FfiConverterOptionalBytesINSTANCE.Read(reader),
		FfiConverterOptionalBytesINSTANCE.Read(reader),
		FfiConverterUint64INSTANCE.Read(reader),
		FfiConverterUint64INSTANCE.Read(reader),
		FfiConverterUint64INSTANCE.Read(reader),
		FfiConverterUint64INSTANCE.Read(reader),
		FfiConverterOptionalCompressionCodecINSTANCE.Read(reader),
		FfiConverterSstTypeINSTANCE.Read(reader),
		FfiConverterUint64INSTANCE.Read(reader),
		FfiConverterUint64INSTANCE.Read(reader),
		FfiConverterFilterFormatINSTANCE.Read(reader),
	}
}

func (c FfiConverterSsTableInfo) Lower(value SsTableInfo) C.RustBuffer {
	return LowerIntoRustBuffer[SsTableInfo](c, value)
}

func (c FfiConverterSsTableInfo) LowerExternal(value SsTableInfo) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[SsTableInfo](c, value))
}

func (c FfiConverterSsTableInfo) Write(writer io.Writer, value SsTableInfo) {
	FfiConverterOptionalBytesINSTANCE.Write(writer, value.FirstEntry)
	FfiConverterOptionalBytesINSTANCE.Write(writer, value.LastEntry)
	FfiConverterUint64INSTANCE.Write(writer, value.IndexOffset)
	FfiConverterUint64INSTANCE.Write(writer, value.IndexLen)
	FfiConverterUint64INSTANCE.Write(writer, value.FilterOffset)
	FfiConverterUint64INSTANCE.Write(writer, value.FilterLen)
	FfiConverterOptionalCompressionCodecINSTANCE.Write(writer, value.CompressionCodec)
	FfiConverterSstTypeINSTANCE.Write(writer, value.SstType)
	FfiConverterUint64INSTANCE.Write(writer, value.StatsOffset)
	FfiConverterUint64INSTANCE.Write(writer, value.StatsLen)
	FfiConverterFilterFormatINSTANCE.Write(writer, value.FilterFormat)
}

type FfiDestroyerSsTableInfo struct{}

func (_ FfiDestroyerSsTableInfo) Destroy(value SsTableInfo) {
	value.Destroy()
}

// Projected SST view used by manifests and sorted runs.
type SsTableView struct {
	// View ULID string.
	Id string
	// Underlying SST handle.
	Sst SsTableHandle
	// Optional projected visible key range.
	VisibleRange *KeyRange
	// Estimated on-disk size in bytes.
	EstimatedSizeBytes uint64
}

func (r *SsTableView) Destroy() {
	FfiDestroyerString{}.Destroy(r.Id)
	FfiDestroyerSsTableHandle{}.Destroy(r.Sst)
	FfiDestroyerOptionalKeyRange{}.Destroy(r.VisibleRange)
	FfiDestroyerUint64{}.Destroy(r.EstimatedSizeBytes)
}

type FfiConverterSsTableView struct{}

var FfiConverterSsTableViewINSTANCE = FfiConverterSsTableView{}

func (c FfiConverterSsTableView) Lift(rb RustBufferI) SsTableView {
	return LiftFromRustBuffer[SsTableView](c, rb)
}

func (c FfiConverterSsTableView) Read(reader io.Reader) SsTableView {
	return SsTableView{
		FfiConverterStringINSTANCE.Read(reader),
		FfiConverterSsTableHandleINSTANCE.Read(reader),
		FfiConverterOptionalKeyRangeINSTANCE.Read(reader),
		FfiConverterUint64INSTANCE.Read(reader),
	}
}

func (c FfiConverterSsTableView) Lower(value SsTableView) C.RustBuffer {
	return LowerIntoRustBuffer[SsTableView](c, value)
}

func (c FfiConverterSsTableView) LowerExternal(value SsTableView) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[SsTableView](c, value))
}

func (c FfiConverterSsTableView) Write(writer io.Writer, value SsTableView) {
	FfiConverterStringINSTANCE.Write(writer, value.Id)
	FfiConverterSsTableHandleINSTANCE.Write(writer, value.Sst)
	FfiConverterOptionalKeyRangeINSTANCE.Write(writer, value.VisibleRange)
	FfiConverterUint64INSTANCE.Write(writer, value.EstimatedSizeBytes)
}

type FfiDestroyerSsTableView struct{}

func (_ FfiDestroyerSsTableView) Destroy(value SsTableView) {
	value.Destroy()
}

// Options for tracing a read operation.
type TracingOptions struct {
	TraceId string
}

func (r *TracingOptions) Destroy() {
	FfiDestroyerString{}.Destroy(r.TraceId)
}

type FfiConverterTracingOptions struct{}

var FfiConverterTracingOptionsINSTANCE = FfiConverterTracingOptions{}

func (c FfiConverterTracingOptions) Lift(rb RustBufferI) TracingOptions {
	return LiftFromRustBuffer[TracingOptions](c, rb)
}

func (c FfiConverterTracingOptions) Read(reader io.Reader) TracingOptions {
	return TracingOptions{
		FfiConverterStringINSTANCE.Read(reader),
	}
}

func (c FfiConverterTracingOptions) Lower(value TracingOptions) C.RustBuffer {
	return LowerIntoRustBuffer[TracingOptions](c, value)
}

func (c FfiConverterTracingOptions) LowerExternal(value TracingOptions) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[TracingOptions](c, value))
}

func (c FfiConverterTracingOptions) Write(writer io.Writer, value TracingOptions) {
	FfiConverterStringINSTANCE.Write(writer, value.TraceId)
}

type FfiDestroyerTracingOptions struct{}

func (_ FfiDestroyerTracingOptions) Destroy(value TracingOptions) {
	value.Destroy()
}

// A compactions snapshot paired with its version ID.
type VersionedCompactions struct {
	// Compactions file version ID.
	Id uint64
	// Compactor epoch recorded in this file.
	CompactorEpoch uint64
	// Recent compactions tracked in this file.
	RecentCompactions []Compaction
}

func (r *VersionedCompactions) Destroy() {
	FfiDestroyerUint64{}.Destroy(r.Id)
	FfiDestroyerUint64{}.Destroy(r.CompactorEpoch)
	FfiDestroyerSequenceCompaction{}.Destroy(r.RecentCompactions)
}

type FfiConverterVersionedCompactions struct{}

var FfiConverterVersionedCompactionsINSTANCE = FfiConverterVersionedCompactions{}

func (c FfiConverterVersionedCompactions) Lift(rb RustBufferI) VersionedCompactions {
	return LiftFromRustBuffer[VersionedCompactions](c, rb)
}

func (c FfiConverterVersionedCompactions) Read(reader io.Reader) VersionedCompactions {
	return VersionedCompactions{
		FfiConverterUint64INSTANCE.Read(reader),
		FfiConverterUint64INSTANCE.Read(reader),
		FfiConverterSequenceCompactionINSTANCE.Read(reader),
	}
}

func (c FfiConverterVersionedCompactions) Lower(value VersionedCompactions) C.RustBuffer {
	return LowerIntoRustBuffer[VersionedCompactions](c, value)
}

func (c FfiConverterVersionedCompactions) LowerExternal(value VersionedCompactions) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[VersionedCompactions](c, value))
}

func (c FfiConverterVersionedCompactions) Write(writer io.Writer, value VersionedCompactions) {
	FfiConverterUint64INSTANCE.Write(writer, value.Id)
	FfiConverterUint64INSTANCE.Write(writer, value.CompactorEpoch)
	FfiConverterSequenceCompactionINSTANCE.Write(writer, value.RecentCompactions)
}

type FfiDestroyerVersionedCompactions struct{}

func (_ FfiDestroyerVersionedCompactions) Destroy(value VersionedCompactions) {
	value.Destroy()
}

// A manifest snapshot paired with its version ID.
type VersionedManifest struct {
	// Manifest version ID.
	Id uint64
	// Writer epoch stored in the manifest.
	WriterEpoch uint64
	// Compactor epoch stored in the manifest.
	CompactorEpoch uint64
	// Referenced external databases.
	ExternalDbs []ExternalDb
	// Whether initialization has completed.
	Initialized bool
	// Last compacted L0 SST view ID, if any.
	LastCompactedL0SstViewId *string
	// Last compacted L0 SST ID, if any.
	LastCompactedL0SstId *string
	// Current L0 SST views (root `prefix=""` tree).
	L0 []SsTableView
	// Current compacted sorted runs (root `prefix=""` tree).
	Compacted []SortedRun
	// Per-segment LSM state for named (non-empty-prefix) segments.
	Segments []Segment
	// Next WAL SST ID to assign.
	NextWalSstId uint64
	// WAL replay watermark.
	ReplayAfterWalId uint64
	// Last persisted L0 clock tick.
	LastL0ClockTick int64
	// Last persisted L0 sequence number.
	LastL0Seq uint64
	// Minimum sequence number still visible to recent snapshots.
	RecentSnapshotMinSeq uint64
	// Tracked checkpoints.
	Checkpoints []Checkpoint
	// Dedicated WAL object store URI, if any.
	WalObjectStoreUri *string
}

func (r *VersionedManifest) Destroy() {
	FfiDestroyerUint64{}.Destroy(r.Id)
	FfiDestroyerUint64{}.Destroy(r.WriterEpoch)
	FfiDestroyerUint64{}.Destroy(r.CompactorEpoch)
	FfiDestroyerSequenceExternalDb{}.Destroy(r.ExternalDbs)
	FfiDestroyerBool{}.Destroy(r.Initialized)
	FfiDestroyerOptionalString{}.Destroy(r.LastCompactedL0SstViewId)
	FfiDestroyerOptionalString{}.Destroy(r.LastCompactedL0SstId)
	FfiDestroyerSequenceSsTableView{}.Destroy(r.L0)
	FfiDestroyerSequenceSortedRun{}.Destroy(r.Compacted)
	FfiDestroyerSequenceSegment{}.Destroy(r.Segments)
	FfiDestroyerUint64{}.Destroy(r.NextWalSstId)
	FfiDestroyerUint64{}.Destroy(r.ReplayAfterWalId)
	FfiDestroyerInt64{}.Destroy(r.LastL0ClockTick)
	FfiDestroyerUint64{}.Destroy(r.LastL0Seq)
	FfiDestroyerUint64{}.Destroy(r.RecentSnapshotMinSeq)
	FfiDestroyerSequenceCheckpoint{}.Destroy(r.Checkpoints)
	FfiDestroyerOptionalString{}.Destroy(r.WalObjectStoreUri)
}

type FfiConverterVersionedManifest struct{}

var FfiConverterVersionedManifestINSTANCE = FfiConverterVersionedManifest{}

func (c FfiConverterVersionedManifest) Lift(rb RustBufferI) VersionedManifest {
	return LiftFromRustBuffer[VersionedManifest](c, rb)
}

func (c FfiConverterVersionedManifest) Read(reader io.Reader) VersionedManifest {
	return VersionedManifest{
		FfiConverterUint64INSTANCE.Read(reader),
		FfiConverterUint64INSTANCE.Read(reader),
		FfiConverterUint64INSTANCE.Read(reader),
		FfiConverterSequenceExternalDbINSTANCE.Read(reader),
		FfiConverterBoolINSTANCE.Read(reader),
		FfiConverterOptionalStringINSTANCE.Read(reader),
		FfiConverterOptionalStringINSTANCE.Read(reader),
		FfiConverterSequenceSsTableViewINSTANCE.Read(reader),
		FfiConverterSequenceSortedRunINSTANCE.Read(reader),
		FfiConverterSequenceSegmentINSTANCE.Read(reader),
		FfiConverterUint64INSTANCE.Read(reader),
		FfiConverterUint64INSTANCE.Read(reader),
		FfiConverterInt64INSTANCE.Read(reader),
		FfiConverterUint64INSTANCE.Read(reader),
		FfiConverterUint64INSTANCE.Read(reader),
		FfiConverterSequenceCheckpointINSTANCE.Read(reader),
		FfiConverterOptionalStringINSTANCE.Read(reader),
	}
}

func (c FfiConverterVersionedManifest) Lower(value VersionedManifest) C.RustBuffer {
	return LowerIntoRustBuffer[VersionedManifest](c, value)
}

func (c FfiConverterVersionedManifest) LowerExternal(value VersionedManifest) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[VersionedManifest](c, value))
}

func (c FfiConverterVersionedManifest) Write(writer io.Writer, value VersionedManifest) {
	FfiConverterUint64INSTANCE.Write(writer, value.Id)
	FfiConverterUint64INSTANCE.Write(writer, value.WriterEpoch)
	FfiConverterUint64INSTANCE.Write(writer, value.CompactorEpoch)
	FfiConverterSequenceExternalDbINSTANCE.Write(writer, value.ExternalDbs)
	FfiConverterBoolINSTANCE.Write(writer, value.Initialized)
	FfiConverterOptionalStringINSTANCE.Write(writer, value.LastCompactedL0SstViewId)
	FfiConverterOptionalStringINSTANCE.Write(writer, value.LastCompactedL0SstId)
	FfiConverterSequenceSsTableViewINSTANCE.Write(writer, value.L0)
	FfiConverterSequenceSortedRunINSTANCE.Write(writer, value.Compacted)
	FfiConverterSequenceSegmentINSTANCE.Write(writer, value.Segments)
	FfiConverterUint64INSTANCE.Write(writer, value.NextWalSstId)
	FfiConverterUint64INSTANCE.Write(writer, value.ReplayAfterWalId)
	FfiConverterInt64INSTANCE.Write(writer, value.LastL0ClockTick)
	FfiConverterUint64INSTANCE.Write(writer, value.LastL0Seq)
	FfiConverterUint64INSTANCE.Write(writer, value.RecentSnapshotMinSeq)
	FfiConverterSequenceCheckpointINSTANCE.Write(writer, value.Checkpoints)
	FfiConverterOptionalStringINSTANCE.Write(writer, value.WalObjectStoreUri)
}

type FfiDestroyerVersionedManifest struct{}

func (_ FfiDestroyerVersionedManifest) Destroy(value VersionedManifest) {
	value.Destroy()
}

// Rows from one fully consumed WAL file.
type WalRows struct {
	// Rows stored in the WAL file. Empty fence WALs produce an empty vector.
	Rows []RowEntry
	// Last WAL file ID fully consumed by this batch.
	LastConsumedWalFileId uint64
	// Epoch of the writer that wrote the WAL file. `None` for fence files and older WAL files.
	WriterEpoch *uint64
}

func (r *WalRows) Destroy() {
	FfiDestroyerSequenceRowEntry{}.Destroy(r.Rows)
	FfiDestroyerUint64{}.Destroy(r.LastConsumedWalFileId)
	FfiDestroyerOptionalUint64{}.Destroy(r.WriterEpoch)
}

type FfiConverterWalRows struct{}

var FfiConverterWalRowsINSTANCE = FfiConverterWalRows{}

func (c FfiConverterWalRows) Lift(rb RustBufferI) WalRows {
	return LiftFromRustBuffer[WalRows](c, rb)
}

func (c FfiConverterWalRows) Read(reader io.Reader) WalRows {
	return WalRows{
		FfiConverterSequenceRowEntryINSTANCE.Read(reader),
		FfiConverterUint64INSTANCE.Read(reader),
		FfiConverterOptionalUint64INSTANCE.Read(reader),
	}
}

func (c FfiConverterWalRows) Lower(value WalRows) C.RustBuffer {
	return LowerIntoRustBuffer[WalRows](c, value)
}

func (c FfiConverterWalRows) LowerExternal(value WalRows) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[WalRows](c, value))
}

func (c FfiConverterWalRows) Write(writer io.Writer, value WalRows) {
	FfiConverterSequenceRowEntryINSTANCE.Write(writer, value.Rows)
	FfiConverterUint64INSTANCE.Write(writer, value.LastConsumedWalFileId)
	FfiConverterOptionalUint64INSTANCE.Write(writer, value.WriterEpoch)
}

type FfiDestroyerWalRows struct{}

func (_ FfiDestroyerWalRows) Destroy(value WalRows) {
	value.Destroy()
}

// Options that control writes and commits.
type WriteOptions struct {
	// Optional caller-supplied sequence number. Zero uses SlateDB's sequence oracle.
	Seqnum uint64
}

func (r *WriteOptions) Destroy() {
	FfiDestroyerUint64{}.Destroy(r.Seqnum)
}

type FfiConverterWriteOptions struct{}

var FfiConverterWriteOptionsINSTANCE = FfiConverterWriteOptions{}

func (c FfiConverterWriteOptions) Lift(rb RustBufferI) WriteOptions {
	return LiftFromRustBuffer[WriteOptions](c, rb)
}

func (c FfiConverterWriteOptions) Read(reader io.Reader) WriteOptions {
	return WriteOptions{
		FfiConverterUint64INSTANCE.Read(reader),
	}
}

func (c FfiConverterWriteOptions) Lower(value WriteOptions) C.RustBuffer {
	return LowerIntoRustBuffer[WriteOptions](c, value)
}

func (c FfiConverterWriteOptions) LowerExternal(value WriteOptions) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[WriteOptions](c, value))
}

func (c FfiConverterWriteOptions) Write(writer io.Writer, value WriteOptions) {
	FfiConverterUint64INSTANCE.Write(writer, value.Seqnum)
}

type FfiDestroyerWriteOptions struct{}

func (_ FfiDestroyerWriteOptions) Destroy(value WriteOptions) {
	value.Destroy()
}

// Error returned by a foreign [`crate::BlockTransformer`] implementation.
// Any other error or exception the foreign method raises becomes `Failed`.
type BlockTransformerCallbackError struct {
	err error
}

// Convenience method to turn *BlockTransformerCallbackError into error
// Avoiding treating nil pointer as non nil error interface
func (err *BlockTransformerCallbackError) AsError() error {
	if err == nil {
		return nil
	} else {
		return err
	}
}

func (err BlockTransformerCallbackError) Error() string {
	return fmt.Sprintf("BlockTransformerCallbackError: %s", err.err.Error())
}

func (err BlockTransformerCallbackError) Unwrap() error {
	return err.err
}

// Err* are used for checking error type with `errors.Is`
var ErrBlockTransformerCallbackErrorFailed = fmt.Errorf("BlockTransformerCallbackErrorFailed")

// Variant structs
// The transform failed with an application-defined message.
type BlockTransformerCallbackErrorFailed struct {
	Message string
}

// The transform failed with an application-defined message.
func NewBlockTransformerCallbackErrorFailed(
	message string,
) *BlockTransformerCallbackError {
	return &BlockTransformerCallbackError{err: &BlockTransformerCallbackErrorFailed{
		Message: message}}
}

func (e BlockTransformerCallbackErrorFailed) destroy() {
	FfiDestroyerString{}.Destroy(e.Message)
}

func (err BlockTransformerCallbackErrorFailed) Error() string {
	return fmt.Sprint("Failed",
		": ",

		"Message=",
		err.Message,
	)
}

func (self BlockTransformerCallbackErrorFailed) Is(target error) bool {
	return target == ErrBlockTransformerCallbackErrorFailed
}

type FfiConverterBlockTransformerCallbackError struct{}

var FfiConverterBlockTransformerCallbackErrorINSTANCE = FfiConverterBlockTransformerCallbackError{}

func (c FfiConverterBlockTransformerCallbackError) Lift(eb RustBufferI) *BlockTransformerCallbackError {
	return LiftFromRustBuffer[*BlockTransformerCallbackError](c, eb)
}

func (c FfiConverterBlockTransformerCallbackError) Lower(value *BlockTransformerCallbackError) C.RustBuffer {
	return LowerIntoRustBuffer[*BlockTransformerCallbackError](c, value)
}

func (c FfiConverterBlockTransformerCallbackError) LowerExternal(value *BlockTransformerCallbackError) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[*BlockTransformerCallbackError](c, value))
}

func (c FfiConverterBlockTransformerCallbackError) Read(reader io.Reader) *BlockTransformerCallbackError {
	errorID := readUint32(reader)

	switch errorID {
	case 1:
		return &BlockTransformerCallbackError{&BlockTransformerCallbackErrorFailed{
			Message: FfiConverterStringINSTANCE.Read(reader),
		}}
	default:
		panic(fmt.Sprintf("Unknown error code %d in FfiConverterBlockTransformerCallbackError.Read()", errorID))
	}
}

func (c FfiConverterBlockTransformerCallbackError) Write(writer io.Writer, value *BlockTransformerCallbackError) {
	switch variantValue := value.err.(type) {
	case *BlockTransformerCallbackErrorFailed:
		writeInt32(writer, 1)
		FfiConverterStringINSTANCE.Write(writer, variantValue.Message)
	default:
		_ = variantValue
		panic(fmt.Sprintf("invalid error value `%v` in FfiConverterBlockTransformerCallbackError.Write", value))
	}
}

type FfiDestroyerBlockTransformerCallbackError struct{}

func (_ FfiDestroyerBlockTransformerCallbackError) Destroy(value *BlockTransformerCallbackError) {
	switch variantValue := value.err.(type) {
	case BlockTransformerCallbackErrorFailed:
		variantValue.destroy()
	default:
		_ = variantValue
		panic(fmt.Sprintf("invalid error value `%v` in FfiDestroyerBlockTransformerCallbackError.Destroy", value))
	}
}

// Cache content that [`crate::Db::warm_sst`] should populate.
type CacheTarget interface {
	Destroy()
}

// Warm all filters on the SST, if any exist.
type CacheTargetFilters struct {
}

func (e CacheTargetFilters) Destroy() {
}

// Warm the SST index.
type CacheTargetIndex struct {
}

func (e CacheTargetIndex) Destroy() {
}

// Warm the SST stats block, if one exists.
type CacheTargetStats struct {
}

func (e CacheTargetStats) Destroy() {
}

// Warm the SST data blocks that overlap `range`. Also warms the index,
// since block planning depends on it.
type CacheTargetData struct {
	Range KeyRange
}

func (e CacheTargetData) Destroy() {
	FfiDestroyerKeyRange{}.Destroy(e.Range)
}

type FfiConverterCacheTarget struct{}

var FfiConverterCacheTargetINSTANCE = FfiConverterCacheTarget{}

func (c FfiConverterCacheTarget) Lift(rb RustBufferI) CacheTarget {
	return LiftFromRustBuffer[CacheTarget](c, rb)
}

func (c FfiConverterCacheTarget) Lower(value CacheTarget) C.RustBuffer {
	return LowerIntoRustBuffer[CacheTarget](c, value)
}

func (c FfiConverterCacheTarget) LowerExternal(value CacheTarget) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[CacheTarget](c, value))
}
func (FfiConverterCacheTarget) Read(reader io.Reader) CacheTarget {
	id := readInt32(reader)
	switch id {
	case 1:
		return CacheTargetFilters{}
	case 2:
		return CacheTargetIndex{}
	case 3:
		return CacheTargetStats{}
	case 4:
		return CacheTargetData{
			FfiConverterKeyRangeINSTANCE.Read(reader),
		}
	default:
		panic(fmt.Sprintf("invalid enum value %v in FfiConverterCacheTarget.Read()", id))
	}
}

func (FfiConverterCacheTarget) Write(writer io.Writer, value CacheTarget) {
	switch variant_value := value.(type) {
	case CacheTargetFilters:
		writeInt32(writer, 1)
	case CacheTargetIndex:
		writeInt32(writer, 2)
	case CacheTargetStats:
		writeInt32(writer, 3)
	case CacheTargetData:
		writeInt32(writer, 4)
		FfiConverterKeyRangeINSTANCE.Write(writer, variant_value.Range)
	default:
		_ = variant_value
		panic(fmt.Sprintf("invalid enum value `%v` in FfiConverterCacheTarget.Write", value))
	}
}

type FfiDestroyerCacheTarget struct{}

func (_ FfiDestroyerCacheTarget) Destroy(value CacheTarget) {
	value.Destroy()
}

// Reason a database or reader reports itself as closed.
type CloseReason uint

const (
	// Closed cleanly by the caller.
	CloseReasonClean CloseReason = 1
	// Closed because another writer fenced this instance.
	CloseReasonFenced CloseReason = 2
	// Closed because of a panic in a background task.
	CloseReasonPanic CloseReason = 3
	// Closed for a reason not modeled explicitly by this binding.
	CloseReasonUnknown CloseReason = 4
)

type FfiConverterCloseReason struct{}

var FfiConverterCloseReasonINSTANCE = FfiConverterCloseReason{}

func (c FfiConverterCloseReason) Lift(rb RustBufferI) CloseReason {
	return LiftFromRustBuffer[CloseReason](c, rb)
}

func (c FfiConverterCloseReason) Lower(value CloseReason) C.RustBuffer {
	return LowerIntoRustBuffer[CloseReason](c, value)
}

func (c FfiConverterCloseReason) LowerExternal(value CloseReason) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[CloseReason](c, value))
}
func (FfiConverterCloseReason) Read(reader io.Reader) CloseReason {
	id := readInt32(reader)
	return CloseReason(id)
}

func (FfiConverterCloseReason) Write(writer io.Writer, value CloseReason) {
	writeInt32(writer, int32(value))
}

type FfiDestroyerCloseReason struct{}

func (_ FfiDestroyerCloseReason) Destroy(value CloseReason) {
}

// Immutable compaction specification. Mirrors the core `CompactionSpec`:
// either a tiered merge into a destination sorted run, or a segment drain.
type CompactionSpec interface {
	Destroy()
}

// Tiered merge: read `sources` and write a single output sorted run with
// id `destination`. An empty `segment` targets the root (`prefix=""`) tree.
type CompactionSpecTiered struct {
	Segment     []byte
	Sources     []SourceId
	Destination uint32
}

func (e CompactionSpecTiered) Destroy() {
	FfiDestroyerBytes{}.Destroy(e.Segment)
	FfiDestroyerSequenceSourceId{}.Destroy(e.Sources)
	FfiDestroyerUint32{}.Destroy(e.Destination)
}

// Segment drain (retention): retire `segment` by detaching the listed
// `sources` (its L0 SSTs and sorted runs). Produces no new sorted run.
type CompactionSpecDrainSegment struct {
	Segment []byte
	Sources []SourceId
}

func (e CompactionSpecDrainSegment) Destroy() {
	FfiDestroyerBytes{}.Destroy(e.Segment)
	FfiDestroyerSequenceSourceId{}.Destroy(e.Sources)
}

type FfiConverterCompactionSpec struct{}

var FfiConverterCompactionSpecINSTANCE = FfiConverterCompactionSpec{}

func (c FfiConverterCompactionSpec) Lift(rb RustBufferI) CompactionSpec {
	return LiftFromRustBuffer[CompactionSpec](c, rb)
}

func (c FfiConverterCompactionSpec) Lower(value CompactionSpec) C.RustBuffer {
	return LowerIntoRustBuffer[CompactionSpec](c, value)
}

func (c FfiConverterCompactionSpec) LowerExternal(value CompactionSpec) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[CompactionSpec](c, value))
}
func (FfiConverterCompactionSpec) Read(reader io.Reader) CompactionSpec {
	id := readInt32(reader)
	switch id {
	case 1:
		return CompactionSpecTiered{
			FfiConverterBytesINSTANCE.Read(reader),
			FfiConverterSequenceSourceIdINSTANCE.Read(reader),
			FfiConverterUint32INSTANCE.Read(reader),
		}
	case 2:
		return CompactionSpecDrainSegment{
			FfiConverterBytesINSTANCE.Read(reader),
			FfiConverterSequenceSourceIdINSTANCE.Read(reader),
		}
	default:
		panic(fmt.Sprintf("invalid enum value %v in FfiConverterCompactionSpec.Read()", id))
	}
}

func (FfiConverterCompactionSpec) Write(writer io.Writer, value CompactionSpec) {
	switch variant_value := value.(type) {
	case CompactionSpecTiered:
		writeInt32(writer, 1)
		FfiConverterBytesINSTANCE.Write(writer, variant_value.Segment)
		FfiConverterSequenceSourceIdINSTANCE.Write(writer, variant_value.Sources)
		FfiConverterUint32INSTANCE.Write(writer, variant_value.Destination)
	case CompactionSpecDrainSegment:
		writeInt32(writer, 2)
		FfiConverterBytesINSTANCE.Write(writer, variant_value.Segment)
		FfiConverterSequenceSourceIdINSTANCE.Write(writer, variant_value.Sources)
	default:
		_ = variant_value
		panic(fmt.Sprintf("invalid enum value `%v` in FfiConverterCompactionSpec.Write", value))
	}
}

type FfiDestroyerCompactionSpec struct{}

func (_ FfiDestroyerCompactionSpec) Destroy(value CompactionSpec) {
	value.Destroy()
}

// Compaction lifecycle state.
type CompactionStatus uint

const (
	CompactionStatusSubmitted CompactionStatus = 1
	CompactionStatusScheduled CompactionStatus = 2
	CompactionStatusRunning   CompactionStatus = 3
	CompactionStatusCompleted CompactionStatus = 4
	CompactionStatusFailed    CompactionStatus = 5
	CompactionStatusCompacted CompactionStatus = 6
)

type FfiConverterCompactionStatus struct{}

var FfiConverterCompactionStatusINSTANCE = FfiConverterCompactionStatus{}

func (c FfiConverterCompactionStatus) Lift(rb RustBufferI) CompactionStatus {
	return LiftFromRustBuffer[CompactionStatus](c, rb)
}

func (c FfiConverterCompactionStatus) Lower(value CompactionStatus) C.RustBuffer {
	return LowerIntoRustBuffer[CompactionStatus](c, value)
}

func (c FfiConverterCompactionStatus) LowerExternal(value CompactionStatus) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[CompactionStatus](c, value))
}
func (FfiConverterCompactionStatus) Read(reader io.Reader) CompactionStatus {
	id := readInt32(reader)
	return CompactionStatus(id)
}

func (FfiConverterCompactionStatus) Write(writer io.Writer, value CompactionStatus) {
	writeInt32(writer, int32(value))
}

type FfiDestroyerCompactionStatus struct{}

func (_ FfiDestroyerCompactionStatus) Destroy(value CompactionStatus) {
}

// Compression codec used for an SSTable.
type CompressionCodec uint

const (
	CompressionCodecSnappy CompressionCodec = 1
	CompressionCodecZlib   CompressionCodec = 2
	CompressionCodecLz4    CompressionCodec = 3
	CompressionCodecZstd   CompressionCodec = 4
)

type FfiConverterCompressionCodec struct{}

var FfiConverterCompressionCodecINSTANCE = FfiConverterCompressionCodec{}

func (c FfiConverterCompressionCodec) Lift(rb RustBufferI) CompressionCodec {
	return LiftFromRustBuffer[CompressionCodec](c, rb)
}

func (c FfiConverterCompressionCodec) Lower(value CompressionCodec) C.RustBuffer {
	return LowerIntoRustBuffer[CompressionCodec](c, value)
}

func (c FfiConverterCompressionCodec) LowerExternal(value CompressionCodec) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[CompressionCodec](c, value))
}
func (FfiConverterCompressionCodec) Read(reader io.Reader) CompressionCodec {
	id := readInt32(reader)
	return CompressionCodec(id)
}

func (FfiConverterCompressionCodec) Write(writer io.Writer, value CompressionCodec) {
	writeInt32(writer, int32(value))
}

type FfiDestroyerCompressionCodec struct{}

func (_ FfiDestroyerCompressionCodec) Destroy(value CompressionCodec) {
}

// Minimum durability level required for data returned by reads and scans.
type DurabilityLevel uint

const (
	// Return only data that has been flushed to remote object storage.
	DurabilityLevelRemote DurabilityLevel = 1
	// Return both remote data and newer in-memory data.
	DurabilityLevelMemory DurabilityLevel = 2
)

type FfiConverterDurabilityLevel struct{}

var FfiConverterDurabilityLevelINSTANCE = FfiConverterDurabilityLevel{}

func (c FfiConverterDurabilityLevel) Lift(rb RustBufferI) DurabilityLevel {
	return LiftFromRustBuffer[DurabilityLevel](c, rb)
}

func (c FfiConverterDurabilityLevel) Lower(value DurabilityLevel) C.RustBuffer {
	return LowerIntoRustBuffer[DurabilityLevel](c, value)
}

func (c FfiConverterDurabilityLevel) LowerExternal(value DurabilityLevel) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[DurabilityLevel](c, value))
}
func (FfiConverterDurabilityLevel) Read(reader io.Reader) DurabilityLevel {
	id := readInt32(reader)
	return DurabilityLevel(id)
}

func (FfiConverterDurabilityLevel) Write(writer io.Writer, value DurabilityLevel) {
	writeInt32(writer, int32(value))
}

type FfiDestroyerDurabilityLevel struct{}

func (_ FfiDestroyerDurabilityLevel) Destroy(value DurabilityLevel) {
}

// Error type returned by the UniFFI bindings.
type Error struct {
	err error
}

// Convenience method to turn *Error into error
// Avoiding treating nil pointer as non nil error interface
func (err *Error) AsError() error {
	if err == nil {
		return nil
	} else {
		return err
	}
}

func (err Error) Error() string {
	return fmt.Sprintf("Error: %s", err.err.Error())
}

func (err Error) Unwrap() error {
	return err.err
}

// Err* are used for checking error type with `errors.Is`
var ErrErrorTransaction = fmt.Errorf("ErrorTransaction")
var ErrErrorClosed = fmt.Errorf("ErrorClosed")
var ErrErrorUnavailable = fmt.Errorf("ErrorUnavailable")
var ErrErrorInvalid = fmt.Errorf("ErrorInvalid")
var ErrErrorData = fmt.Errorf("ErrorData")
var ErrErrorInternal = fmt.Errorf("ErrorInternal")

// Variant structs
// Transaction-specific failure.
type ErrorTransaction struct {
	Message string
}

// Transaction-specific failure.
func NewErrorTransaction(
	message string,
) *Error {
	return &Error{err: &ErrorTransaction{
		Message: message}}
}

func (e ErrorTransaction) destroy() {
	FfiDestroyerString{}.Destroy(e.Message)
}

func (err ErrorTransaction) Error() string {
	return fmt.Sprint("Transaction",
		": ",

		"Message=",
		err.Message,
	)
}

func (self ErrorTransaction) Is(target error) bool {
	return target == ErrErrorTransaction
}

// Operation attempted on a closed handle.
type ErrorClosed struct {
	Reason  CloseReason
	Message string
}

// Operation attempted on a closed handle.
func NewErrorClosed(
	reason CloseReason,
	message string,
) *Error {
	return &Error{err: &ErrorClosed{
		Reason:  reason,
		Message: message}}
}

func (e ErrorClosed) destroy() {
	FfiDestroyerCloseReason{}.Destroy(e.Reason)
	FfiDestroyerString{}.Destroy(e.Message)
}

func (err ErrorClosed) Error() string {
	return fmt.Sprint("Closed",
		": ",

		"Reason=",
		err.Reason,
		", ",
		"Message=",
		err.Message,
	)
}

func (self ErrorClosed) Is(target error) bool {
	return target == ErrErrorClosed
}

// Temporary unavailability, such as an unavailable dependency.
type ErrorUnavailable struct {
	Message string
}

// Temporary unavailability, such as an unavailable dependency.
func NewErrorUnavailable(
	message string,
) *Error {
	return &Error{err: &ErrorUnavailable{
		Message: message}}
}

func (e ErrorUnavailable) destroy() {
	FfiDestroyerString{}.Destroy(e.Message)
}

func (err ErrorUnavailable) Error() string {
	return fmt.Sprint("Unavailable",
		": ",

		"Message=",
		err.Message,
	)
}

func (self ErrorUnavailable) Is(target error) bool {
	return target == ErrErrorUnavailable
}

// Invalid input or invalid API usage.
type ErrorInvalid struct {
	Message string
}

// Invalid input or invalid API usage.
func NewErrorInvalid(
	message string,
) *Error {
	return &Error{err: &ErrorInvalid{
		Message: message}}
}

func (e ErrorInvalid) destroy() {
	FfiDestroyerString{}.Destroy(e.Message)
}

func (err ErrorInvalid) Error() string {
	return fmt.Sprint("Invalid",
		": ",

		"Message=",
		err.Message,
	)
}

func (self ErrorInvalid) Is(target error) bool {
	return target == ErrErrorInvalid
}

// Corrupt, missing, or otherwise invalid data was encountered.
type ErrorData struct {
	Message string
}

// Corrupt, missing, or otherwise invalid data was encountered.
func NewErrorData(
	message string,
) *Error {
	return &Error{err: &ErrorData{
		Message: message}}
}

func (e ErrorData) destroy() {
	FfiDestroyerString{}.Destroy(e.Message)
}

func (err ErrorData) Error() string {
	return fmt.Sprint("Data",
		": ",

		"Message=",
		err.Message,
	)
}

func (self ErrorData) Is(target error) bool {
	return target == ErrErrorData
}

// Internal failure inside SlateDB or the binding layer.
type ErrorInternal struct {
	Message string
}

// Internal failure inside SlateDB or the binding layer.
func NewErrorInternal(
	message string,
) *Error {
	return &Error{err: &ErrorInternal{
		Message: message}}
}

func (e ErrorInternal) destroy() {
	FfiDestroyerString{}.Destroy(e.Message)
}

func (err ErrorInternal) Error() string {
	return fmt.Sprint("Internal",
		": ",

		"Message=",
		err.Message,
	)
}

func (self ErrorInternal) Is(target error) bool {
	return target == ErrErrorInternal
}

type FfiConverterError struct{}

var FfiConverterErrorINSTANCE = FfiConverterError{}

func (c FfiConverterError) Lift(eb RustBufferI) *Error {
	return LiftFromRustBuffer[*Error](c, eb)
}

func (c FfiConverterError) Lower(value *Error) C.RustBuffer {
	return LowerIntoRustBuffer[*Error](c, value)
}

func (c FfiConverterError) LowerExternal(value *Error) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[*Error](c, value))
}

func (c FfiConverterError) Read(reader io.Reader) *Error {
	errorID := readUint32(reader)

	switch errorID {
	case 1:
		return &Error{&ErrorTransaction{
			Message: FfiConverterStringINSTANCE.Read(reader),
		}}
	case 2:
		return &Error{&ErrorClosed{
			Reason:  FfiConverterCloseReasonINSTANCE.Read(reader),
			Message: FfiConverterStringINSTANCE.Read(reader),
		}}
	case 3:
		return &Error{&ErrorUnavailable{
			Message: FfiConverterStringINSTANCE.Read(reader),
		}}
	case 4:
		return &Error{&ErrorInvalid{
			Message: FfiConverterStringINSTANCE.Read(reader),
		}}
	case 5:
		return &Error{&ErrorData{
			Message: FfiConverterStringINSTANCE.Read(reader),
		}}
	case 6:
		return &Error{&ErrorInternal{
			Message: FfiConverterStringINSTANCE.Read(reader),
		}}
	default:
		panic(fmt.Sprintf("Unknown error code %d in FfiConverterError.Read()", errorID))
	}
}

func (c FfiConverterError) Write(writer io.Writer, value *Error) {
	switch variantValue := value.err.(type) {
	case *ErrorTransaction:
		writeInt32(writer, 1)
		FfiConverterStringINSTANCE.Write(writer, variantValue.Message)
	case *ErrorClosed:
		writeInt32(writer, 2)
		FfiConverterCloseReasonINSTANCE.Write(writer, variantValue.Reason)
		FfiConverterStringINSTANCE.Write(writer, variantValue.Message)
	case *ErrorUnavailable:
		writeInt32(writer, 3)
		FfiConverterStringINSTANCE.Write(writer, variantValue.Message)
	case *ErrorInvalid:
		writeInt32(writer, 4)
		FfiConverterStringINSTANCE.Write(writer, variantValue.Message)
	case *ErrorData:
		writeInt32(writer, 5)
		FfiConverterStringINSTANCE.Write(writer, variantValue.Message)
	case *ErrorInternal:
		writeInt32(writer, 6)
		FfiConverterStringINSTANCE.Write(writer, variantValue.Message)
	default:
		_ = variantValue
		panic(fmt.Sprintf("invalid error value `%v` in FfiConverterError.Write", value))
	}
}

type FfiDestroyerError struct{}

func (_ FfiDestroyerError) Destroy(value *Error) {
	switch variantValue := value.err.(type) {
	case ErrorTransaction:
		variantValue.destroy()
	case ErrorClosed:
		variantValue.destroy()
	case ErrorUnavailable:
		variantValue.destroy()
	case ErrorInvalid:
		variantValue.destroy()
	case ErrorData:
		variantValue.destroy()
	case ErrorInternal:
		variantValue.destroy()
	default:
		_ = variantValue
		panic(fmt.Sprintf("invalid error value `%v` in FfiDestroyerError.Destroy", value))
	}
}

// Opaque caller-supplied context forwarded to custom filter policies at
// query time.
//
// Custom filter policies read this to parametrize their evaluation; built-in
// policies (including the bloom filter) ignore it. The payload is opaque to
// SlateDB; the receiving policy is responsible for any decoding.
type FilterContext interface {
	Destroy()
}

// Variable-length payload. Maps to [`slatedb::FilterContext::Bytes`].
type FilterContextBytes struct {
	Payload []byte
}

func (e FilterContextBytes) Destroy() {
	FfiDestroyerBytes{}.Destroy(e.Payload)
}

type FfiConverterFilterContext struct{}

var FfiConverterFilterContextINSTANCE = FfiConverterFilterContext{}

func (c FfiConverterFilterContext) Lift(rb RustBufferI) FilterContext {
	return LiftFromRustBuffer[FilterContext](c, rb)
}

func (c FfiConverterFilterContext) Lower(value FilterContext) C.RustBuffer {
	return LowerIntoRustBuffer[FilterContext](c, value)
}

func (c FfiConverterFilterContext) LowerExternal(value FilterContext) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[FilterContext](c, value))
}
func (FfiConverterFilterContext) Read(reader io.Reader) FilterContext {
	id := readInt32(reader)
	switch id {
	case 1:
		return FilterContextBytes{
			FfiConverterBytesINSTANCE.Read(reader),
		}
	default:
		panic(fmt.Sprintf("invalid enum value %v in FfiConverterFilterContext.Read()", id))
	}
}

func (FfiConverterFilterContext) Write(writer io.Writer, value FilterContext) {
	switch variant_value := value.(type) {
	case FilterContextBytes:
		writeInt32(writer, 1)
		FfiConverterBytesINSTANCE.Write(writer, variant_value.Payload)
	default:
		_ = variant_value
		panic(fmt.Sprintf("invalid enum value `%v` in FfiConverterFilterContext.Write", value))
	}
}

type FfiDestroyerFilterContext struct{}

func (_ FfiDestroyerFilterContext) Destroy(value FilterContext) {
	value.Destroy()
}

// Filter block format stored in SST metadata.
type FilterFormat uint

const (
	FilterFormatLegacy    FilterFormat = 1
	FilterFormatComposite FilterFormat = 2
)

type FfiConverterFilterFormat struct{}

var FfiConverterFilterFormatINSTANCE = FfiConverterFilterFormat{}

func (c FfiConverterFilterFormat) Lift(rb RustBufferI) FilterFormat {
	return LiftFromRustBuffer[FilterFormat](c, rb)
}

func (c FfiConverterFilterFormat) Lower(value FilterFormat) C.RustBuffer {
	return LowerIntoRustBuffer[FilterFormat](c, value)
}

func (c FfiConverterFilterFormat) LowerExternal(value FilterFormat) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[FilterFormat](c, value))
}
func (FfiConverterFilterFormat) Read(reader io.Reader) FilterFormat {
	id := readInt32(reader)
	return FilterFormat(id)
}

func (FfiConverterFilterFormat) Write(writer io.Writer, value FilterFormat) {
	writeInt32(writer, int32(value))
}

type FfiDestroyerFilterFormat struct{}

func (_ FfiDestroyerFilterFormat) Destroy(value FilterFormat) {
}

// Storage layer targeted by an explicit flush.
type FlushType uint

const (
	// Flush the active memtable and any immutable memtables to object storage.
	FlushTypeMemTable FlushType = 1
	// Flush the active WAL and any immutable WAL segments to object storage.
	FlushTypeWal FlushType = 2
)

type FfiConverterFlushType struct{}

var FfiConverterFlushTypeINSTANCE = FfiConverterFlushType{}

func (c FfiConverterFlushType) Lift(rb RustBufferI) FlushType {
	return LiftFromRustBuffer[FlushType](c, rb)
}

func (c FfiConverterFlushType) Lower(value FlushType) C.RustBuffer {
	return LowerIntoRustBuffer[FlushType](c, value)
}

func (c FfiConverterFlushType) LowerExternal(value FlushType) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[FlushType](c, value))
}
func (FfiConverterFlushType) Read(reader io.Reader) FlushType {
	id := readInt32(reader)
	return FlushType(id)
}

func (FfiConverterFlushType) Write(writer io.Writer, value FlushType) {
	writeInt32(writer, int32(value))
}

type FfiDestroyerFlushType struct{}

func (_ FfiDestroyerFlushType) Destroy(value FlushType) {
}

// Selects when a hybrid cache writes an entry to disk.
type FoyerWritePolicy uint

const (
	// Write an entry when the memory tier evicts it, or when the cache shuts down. The shutdown
	// writes the whole memory tier at once, and drops entries if the memory tier is larger than
	// `buffer_pool_size`.
	FoyerWritePolicyOnEviction FoyerWritePolicy = 1
	// Write an entry when the cache inserts it.
	FoyerWritePolicyOnInsertion FoyerWritePolicy = 2
)

type FfiConverterFoyerWritePolicy struct{}

var FfiConverterFoyerWritePolicyINSTANCE = FfiConverterFoyerWritePolicy{}

func (c FfiConverterFoyerWritePolicy) Lift(rb RustBufferI) FoyerWritePolicy {
	return LiftFromRustBuffer[FoyerWritePolicy](c, rb)
}

func (c FfiConverterFoyerWritePolicy) Lower(value FoyerWritePolicy) C.RustBuffer {
	return LowerIntoRustBuffer[FoyerWritePolicy](c, value)
}

func (c FfiConverterFoyerWritePolicy) LowerExternal(value FoyerWritePolicy) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[FoyerWritePolicy](c, value))
}
func (FfiConverterFoyerWritePolicy) Read(reader io.Reader) FoyerWritePolicy {
	id := readInt32(reader)
	return FoyerWritePolicy(id)
}

func (FfiConverterFoyerWritePolicy) Write(writer io.Writer, value FoyerWritePolicy) {
	writeInt32(writer, int32(value))
}

type FfiDestroyerFoyerWritePolicy struct{}

func (_ FfiDestroyerFoyerWritePolicy) Destroy(value FoyerWritePolicy) {
}

// Isolation level used when starting a transaction.
type IsolationLevel uint

const (
	// Reads see a stable snapshot without full serializable conflict checking.
	IsolationLevelSnapshot IsolationLevel = 1
	// Reads see a stable snapshot with serializable conflict detection.
	IsolationLevelSerializableSnapshot IsolationLevel = 2
)

type FfiConverterIsolationLevel struct{}

var FfiConverterIsolationLevelINSTANCE = FfiConverterIsolationLevel{}

func (c FfiConverterIsolationLevel) Lift(rb RustBufferI) IsolationLevel {
	return LiftFromRustBuffer[IsolationLevel](c, rb)
}

func (c FfiConverterIsolationLevel) Lower(value IsolationLevel) C.RustBuffer {
	return LowerIntoRustBuffer[IsolationLevel](c, value)
}

func (c FfiConverterIsolationLevel) LowerExternal(value IsolationLevel) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[IsolationLevel](c, value))
}
func (FfiConverterIsolationLevel) Read(reader io.Reader) IsolationLevel {
	id := readInt32(reader)
	return IsolationLevel(id)
}

func (FfiConverterIsolationLevel) Write(writer io.Writer, value IsolationLevel) {
	writeInt32(writer, int32(value))
}

type FfiDestroyerIsolationLevel struct{}

func (_ FfiDestroyerIsolationLevel) Destroy(value IsolationLevel) {
}

// The iteration order for a scan.
type IterationOrder uint

const (
	IterationOrderAscending  IterationOrder = 1
	IterationOrderDescending IterationOrder = 2
)

type FfiConverterIterationOrder struct{}

var FfiConverterIterationOrderINSTANCE = FfiConverterIterationOrder{}

func (c FfiConverterIterationOrder) Lift(rb RustBufferI) IterationOrder {
	return LiftFromRustBuffer[IterationOrder](c, rb)
}

func (c FfiConverterIterationOrder) Lower(value IterationOrder) C.RustBuffer {
	return LowerIntoRustBuffer[IterationOrder](c, value)
}

func (c FfiConverterIterationOrder) LowerExternal(value IterationOrder) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[IterationOrder](c, value))
}
func (FfiConverterIterationOrder) Read(reader io.Reader) IterationOrder {
	id := readInt32(reader)
	return IterationOrder(id)
}

func (FfiConverterIterationOrder) Write(writer io.Writer, value IterationOrder) {
	writeInt32(writer, int32(value))
}

type FfiDestroyerIterationOrder struct{}

func (_ FfiDestroyerIterationOrder) Destroy(value IterationOrder) {
}

// Log level used by [`init_logging`].
type LogLevel uint

const (
	// Disable logging.
	LogLevelOff LogLevel = 1
	// Error-level logs only.
	LogLevelError LogLevel = 2
	// Warning and error logs.
	LogLevelWarn LogLevel = 3
	// Info, warning, and error logs.
	LogLevelInfo LogLevel = 4
	// Debug, info, warning, and error logs.
	LogLevelDebug LogLevel = 5
	// Trace and all higher-severity logs.
	LogLevelTrace LogLevel = 6
)

type FfiConverterLogLevel struct{}

var FfiConverterLogLevelINSTANCE = FfiConverterLogLevel{}

func (c FfiConverterLogLevel) Lift(rb RustBufferI) LogLevel {
	return LiftFromRustBuffer[LogLevel](c, rb)
}

func (c FfiConverterLogLevel) Lower(value LogLevel) C.RustBuffer {
	return LowerIntoRustBuffer[LogLevel](c, value)
}

func (c FfiConverterLogLevel) LowerExternal(value LogLevel) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[LogLevel](c, value))
}
func (FfiConverterLogLevel) Read(reader io.Reader) LogLevel {
	id := readInt32(reader)
	return LogLevel(id)
}

func (FfiConverterLogLevel) Write(writer io.Writer, value LogLevel) {
	writeInt32(writer, int32(value))
}

type FfiDestroyerLogLevel struct{}

func (_ FfiDestroyerLogLevel) Destroy(value LogLevel) {
}

// Error returned by a foreign [`crate::MergeOperator`] implementation.
type MergeOperatorCallbackError struct {
	err error
}

// Convenience method to turn *MergeOperatorCallbackError into error
// Avoiding treating nil pointer as non nil error interface
func (err *MergeOperatorCallbackError) AsError() error {
	if err == nil {
		return nil
	} else {
		return err
	}
}

func (err MergeOperatorCallbackError) Error() string {
	return fmt.Sprintf("MergeOperatorCallbackError: %s", err.err.Error())
}

func (err MergeOperatorCallbackError) Unwrap() error {
	return err.err
}

// Err* are used for checking error type with `errors.Is`
var ErrMergeOperatorCallbackErrorFailed = fmt.Errorf("MergeOperatorCallbackErrorFailed")

// Variant structs
// The merge callback failed with an application-defined message.
type MergeOperatorCallbackErrorFailed struct {
	Message string
}

// The merge callback failed with an application-defined message.
func NewMergeOperatorCallbackErrorFailed(
	message string,
) *MergeOperatorCallbackError {
	return &MergeOperatorCallbackError{err: &MergeOperatorCallbackErrorFailed{
		Message: message}}
}

func (e MergeOperatorCallbackErrorFailed) destroy() {
	FfiDestroyerString{}.Destroy(e.Message)
}

func (err MergeOperatorCallbackErrorFailed) Error() string {
	return fmt.Sprint("Failed",
		": ",

		"Message=",
		err.Message,
	)
}

func (self MergeOperatorCallbackErrorFailed) Is(target error) bool {
	return target == ErrMergeOperatorCallbackErrorFailed
}

type FfiConverterMergeOperatorCallbackError struct{}

var FfiConverterMergeOperatorCallbackErrorINSTANCE = FfiConverterMergeOperatorCallbackError{}

func (c FfiConverterMergeOperatorCallbackError) Lift(eb RustBufferI) *MergeOperatorCallbackError {
	return LiftFromRustBuffer[*MergeOperatorCallbackError](c, eb)
}

func (c FfiConverterMergeOperatorCallbackError) Lower(value *MergeOperatorCallbackError) C.RustBuffer {
	return LowerIntoRustBuffer[*MergeOperatorCallbackError](c, value)
}

func (c FfiConverterMergeOperatorCallbackError) LowerExternal(value *MergeOperatorCallbackError) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[*MergeOperatorCallbackError](c, value))
}

func (c FfiConverterMergeOperatorCallbackError) Read(reader io.Reader) *MergeOperatorCallbackError {
	errorID := readUint32(reader)

	switch errorID {
	case 1:
		return &MergeOperatorCallbackError{&MergeOperatorCallbackErrorFailed{
			Message: FfiConverterStringINSTANCE.Read(reader),
		}}
	default:
		panic(fmt.Sprintf("Unknown error code %d in FfiConverterMergeOperatorCallbackError.Read()", errorID))
	}
}

func (c FfiConverterMergeOperatorCallbackError) Write(writer io.Writer, value *MergeOperatorCallbackError) {
	switch variantValue := value.err.(type) {
	case *MergeOperatorCallbackErrorFailed:
		writeInt32(writer, 1)
		FfiConverterStringINSTANCE.Write(writer, variantValue.Message)
	default:
		_ = variantValue
		panic(fmt.Sprintf("invalid error value `%v` in FfiConverterMergeOperatorCallbackError.Write", value))
	}
}

type FfiDestroyerMergeOperatorCallbackError struct{}

func (_ FfiDestroyerMergeOperatorCallbackError) Destroy(value *MergeOperatorCallbackError) {
	switch variantValue := value.err.(type) {
	case MergeOperatorCallbackErrorFailed:
		variantValue.destroy()
	default:
		_ = variantValue
		panic(fmt.Sprintf("invalid error value `%v` in FfiDestroyerMergeOperatorCallbackError.Destroy", value))
	}
}

// Value stored in a metric snapshot.
type MetricValue interface {
	Destroy()
}

// Monotonic counter value.
type MetricValueCounter struct {
	Field0 uint64
}

func (e MetricValueCounter) Destroy() {
	FfiDestroyerUint64{}.Destroy(e.Field0)
}

// Gauge value.
type MetricValueGauge struct {
	Field0 int64
}

func (e MetricValueGauge) Destroy() {
	FfiDestroyerInt64{}.Destroy(e.Field0)
}

// Up/down counter value.
type MetricValueUpDownCounter struct {
	Field0 int64
}

func (e MetricValueUpDownCounter) Destroy() {
	FfiDestroyerInt64{}.Destroy(e.Field0)
}

// Histogram summary and buckets.
type MetricValueHistogram struct {
	Field0 HistogramMetricValue
}

func (e MetricValueHistogram) Destroy() {
	FfiDestroyerHistogramMetricValue{}.Destroy(e.Field0)
}

type FfiConverterMetricValue struct{}

var FfiConverterMetricValueINSTANCE = FfiConverterMetricValue{}

func (c FfiConverterMetricValue) Lift(rb RustBufferI) MetricValue {
	return LiftFromRustBuffer[MetricValue](c, rb)
}

func (c FfiConverterMetricValue) Lower(value MetricValue) C.RustBuffer {
	return LowerIntoRustBuffer[MetricValue](c, value)
}

func (c FfiConverterMetricValue) LowerExternal(value MetricValue) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[MetricValue](c, value))
}
func (FfiConverterMetricValue) Read(reader io.Reader) MetricValue {
	id := readInt32(reader)
	switch id {
	case 1:
		return MetricValueCounter{
			FfiConverterUint64INSTANCE.Read(reader),
		}
	case 2:
		return MetricValueGauge{
			FfiConverterInt64INSTANCE.Read(reader),
		}
	case 3:
		return MetricValueUpDownCounter{
			FfiConverterInt64INSTANCE.Read(reader),
		}
	case 4:
		return MetricValueHistogram{
			FfiConverterHistogramMetricValueINSTANCE.Read(reader),
		}
	default:
		panic(fmt.Sprintf("invalid enum value %v in FfiConverterMetricValue.Read()", id))
	}
}

func (FfiConverterMetricValue) Write(writer io.Writer, value MetricValue) {
	switch variant_value := value.(type) {
	case MetricValueCounter:
		writeInt32(writer, 1)
		FfiConverterUint64INSTANCE.Write(writer, variant_value.Field0)
	case MetricValueGauge:
		writeInt32(writer, 2)
		FfiConverterInt64INSTANCE.Write(writer, variant_value.Field0)
	case MetricValueUpDownCounter:
		writeInt32(writer, 3)
		FfiConverterInt64INSTANCE.Write(writer, variant_value.Field0)
	case MetricValueHistogram:
		writeInt32(writer, 4)
		FfiConverterHistogramMetricValueINSTANCE.Write(writer, variant_value.Field0)
	default:
		_ = variant_value
		panic(fmt.Sprintf("invalid enum value `%v` in FfiConverterMetricValue.Write", value))
	}
}

type FfiDestroyerMetricValue struct{}

func (_ FfiDestroyerMetricValue) Destroy(value MetricValue) {
	value.Destroy()
}

// Backing provider targeted by an [`ObjectStoreBuilder`].
type ObjectStoreType uint

const (
	// Amazon S3, or an S3-compatible store.
	ObjectStoreTypeS3 ObjectStoreType = 1
	// Azure Blob Storage.
	ObjectStoreTypeAzure ObjectStoreType = 2
	// Google Cloud Storage.
	ObjectStoreTypeGcs ObjectStoreType = 3
	// A local filesystem rooted at the path given to `with_url` or the
	// `local_path` config entry.
	ObjectStoreTypeLocal ObjectStoreType = 4
	// An in-memory store, useful for tests.
	ObjectStoreTypeInMemory ObjectStoreType = 5
)

type FfiConverterObjectStoreType struct{}

var FfiConverterObjectStoreTypeINSTANCE = FfiConverterObjectStoreType{}

func (c FfiConverterObjectStoreType) Lift(rb RustBufferI) ObjectStoreType {
	return LiftFromRustBuffer[ObjectStoreType](c, rb)
}

func (c FfiConverterObjectStoreType) Lower(value ObjectStoreType) C.RustBuffer {
	return LowerIntoRustBuffer[ObjectStoreType](c, value)
}

func (c FfiConverterObjectStoreType) LowerExternal(value ObjectStoreType) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[ObjectStoreType](c, value))
}
func (FfiConverterObjectStoreType) Read(reader io.Reader) ObjectStoreType {
	id := readInt32(reader)
	return ObjectStoreType(id)
}

func (FfiConverterObjectStoreType) Write(writer io.Writer, value ObjectStoreType) {
	writeInt32(writer, int32(value))
}

type FfiDestroyerObjectStoreType struct{}

func (_ FfiDestroyerObjectStoreType) Destroy(value ObjectStoreType) {
}

// Identifies the target of a [`PrefixExtractor::prefix_len`] query.
type PrefixTarget interface {
	Destroy()
}

// A complete key, supplied either during SST construction or a point lookup.
type PrefixTargetPoint struct {
	Key []byte
}

func (e PrefixTargetPoint) Destroy() {
	FfiDestroyerBytes{}.Destroy(e.Key)
}

// A scan prefix supplied during a prefix scan.
type PrefixTargetPrefix struct {
	Prefix []byte
}

func (e PrefixTargetPrefix) Destroy() {
	FfiDestroyerBytes{}.Destroy(e.Prefix)
}

type FfiConverterPrefixTarget struct{}

var FfiConverterPrefixTargetINSTANCE = FfiConverterPrefixTarget{}

func (c FfiConverterPrefixTarget) Lift(rb RustBufferI) PrefixTarget {
	return LiftFromRustBuffer[PrefixTarget](c, rb)
}

func (c FfiConverterPrefixTarget) Lower(value PrefixTarget) C.RustBuffer {
	return LowerIntoRustBuffer[PrefixTarget](c, value)
}

func (c FfiConverterPrefixTarget) LowerExternal(value PrefixTarget) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[PrefixTarget](c, value))
}
func (FfiConverterPrefixTarget) Read(reader io.Reader) PrefixTarget {
	id := readInt32(reader)
	switch id {
	case 1:
		return PrefixTargetPoint{
			FfiConverterBytesINSTANCE.Read(reader),
		}
	case 2:
		return PrefixTargetPrefix{
			FfiConverterBytesINSTANCE.Read(reader),
		}
	default:
		panic(fmt.Sprintf("invalid enum value %v in FfiConverterPrefixTarget.Read()", id))
	}
}

func (FfiConverterPrefixTarget) Write(writer io.Writer, value PrefixTarget) {
	switch variant_value := value.(type) {
	case PrefixTargetPoint:
		writeInt32(writer, 1)
		FfiConverterBytesINSTANCE.Write(writer, variant_value.Key)
	case PrefixTargetPrefix:
		writeInt32(writer, 2)
		FfiConverterBytesINSTANCE.Write(writer, variant_value.Prefix)
	default:
		_ = variant_value
		panic(fmt.Sprintf("invalid enum value `%v` in FfiConverterPrefixTarget.Write", value))
	}
}

type FfiDestroyerPrefixTarget struct{}

func (_ FfiDestroyerPrefixTarget) Destroy(value PrefixTarget) {
	value.Destroy()
}

// Determines how a [`crate::DbReader`] chooses and refreshes database state.
type ReaderMode interface {
	Destroy()
}

// Create and maintain checkpoints while following the latest database state.
type ReaderModeManagedCheckpoint struct {
}

func (e ReaderModeManagedCheckpoint) Destroy() {
}

// Remain pinned to the database state referenced by the supplied checkpoint UUID string.
type ReaderModeCheckpoint struct {
	Field0 string
}

func (e ReaderModeCheckpoint) Destroy() {
	FfiDestroyerString{}.Destroy(e.Field0)
}

// Follow the latest manifest without creating or maintaining a checkpoint.
type ReaderModeFollowLatest struct {
}

func (e ReaderModeFollowLatest) Destroy() {
}

type FfiConverterReaderMode struct{}

var FfiConverterReaderModeINSTANCE = FfiConverterReaderMode{}

func (c FfiConverterReaderMode) Lift(rb RustBufferI) ReaderMode {
	return LiftFromRustBuffer[ReaderMode](c, rb)
}

func (c FfiConverterReaderMode) Lower(value ReaderMode) C.RustBuffer {
	return LowerIntoRustBuffer[ReaderMode](c, value)
}

func (c FfiConverterReaderMode) LowerExternal(value ReaderMode) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[ReaderMode](c, value))
}
func (FfiConverterReaderMode) Read(reader io.Reader) ReaderMode {
	id := readInt32(reader)
	switch id {
	case 1:
		return ReaderModeManagedCheckpoint{}
	case 2:
		return ReaderModeCheckpoint{
			FfiConverterStringINSTANCE.Read(reader),
		}
	case 3:
		return ReaderModeFollowLatest{}
	default:
		panic(fmt.Sprintf("invalid enum value %v in FfiConverterReaderMode.Read()", id))
	}
}

func (FfiConverterReaderMode) Write(writer io.Writer, value ReaderMode) {
	switch variant_value := value.(type) {
	case ReaderModeManagedCheckpoint:
		writeInt32(writer, 1)
	case ReaderModeCheckpoint:
		writeInt32(writer, 2)
		FfiConverterStringINSTANCE.Write(writer, variant_value.Field0)
	case ReaderModeFollowLatest:
		writeInt32(writer, 3)
	default:
		_ = variant_value
		panic(fmt.Sprintf("invalid enum value `%v` in FfiConverterReaderMode.Write", value))
	}
}

type FfiDestroyerReaderMode struct{}

func (_ FfiDestroyerReaderMode) Destroy(value ReaderMode) {
	value.Destroy()
}

// Kind of row entry stored in WAL iteration results.
type RowEntryKind uint

const (
	// A regular value row.
	RowEntryKindValue RowEntryKind = 1
	// A delete tombstone.
	RowEntryKindTombstone RowEntryKind = 2
	// A merge operand row.
	RowEntryKindMerge RowEntryKind = 3
)

type FfiConverterRowEntryKind struct{}

var FfiConverterRowEntryKindINSTANCE = FfiConverterRowEntryKind{}

func (c FfiConverterRowEntryKind) Lift(rb RustBufferI) RowEntryKind {
	return LiftFromRustBuffer[RowEntryKind](c, rb)
}

func (c FfiConverterRowEntryKind) Lower(value RowEntryKind) C.RustBuffer {
	return LowerIntoRustBuffer[RowEntryKind](c, value)
}

func (c FfiConverterRowEntryKind) LowerExternal(value RowEntryKind) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[RowEntryKind](c, value))
}
func (FfiConverterRowEntryKind) Read(reader io.Reader) RowEntryKind {
	id := readInt32(reader)
	return RowEntryKind(id)
}

func (FfiConverterRowEntryKind) Write(writer io.Writer, value RowEntryKind) {
	writeInt32(writer, int32(value))
}

type FfiDestroyerRowEntryKind struct{}

func (_ FfiDestroyerRowEntryKind) Destroy(value RowEntryKind) {
}

// Error returned by a foreign [`crate::SegmentFilter`] implementation.
// Any other error or exception the foreign method raises becomes `Failed`.
type SegmentFilterCallbackError struct {
	err error
}

// Convenience method to turn *SegmentFilterCallbackError into error
// Avoiding treating nil pointer as non nil error interface
func (err *SegmentFilterCallbackError) AsError() error {
	if err == nil {
		return nil
	} else {
		return err
	}
}

func (err SegmentFilterCallbackError) Error() string {
	return fmt.Sprintf("SegmentFilterCallbackError: %s", err.err.Error())
}

func (err SegmentFilterCallbackError) Unwrap() error {
	return err.err
}

// Err* are used for checking error type with `errors.Is`
var ErrSegmentFilterCallbackErrorFailed = fmt.Errorf("SegmentFilterCallbackErrorFailed")

// Variant structs
// The filter failed with an application-defined message.
type SegmentFilterCallbackErrorFailed struct {
	Message string
}

// The filter failed with an application-defined message.
func NewSegmentFilterCallbackErrorFailed(
	message string,
) *SegmentFilterCallbackError {
	return &SegmentFilterCallbackError{err: &SegmentFilterCallbackErrorFailed{
		Message: message}}
}

func (e SegmentFilterCallbackErrorFailed) destroy() {
	FfiDestroyerString{}.Destroy(e.Message)
}

func (err SegmentFilterCallbackErrorFailed) Error() string {
	return fmt.Sprint("Failed",
		": ",

		"Message=",
		err.Message,
	)
}

func (self SegmentFilterCallbackErrorFailed) Is(target error) bool {
	return target == ErrSegmentFilterCallbackErrorFailed
}

type FfiConverterSegmentFilterCallbackError struct{}

var FfiConverterSegmentFilterCallbackErrorINSTANCE = FfiConverterSegmentFilterCallbackError{}

func (c FfiConverterSegmentFilterCallbackError) Lift(eb RustBufferI) *SegmentFilterCallbackError {
	return LiftFromRustBuffer[*SegmentFilterCallbackError](c, eb)
}

func (c FfiConverterSegmentFilterCallbackError) Lower(value *SegmentFilterCallbackError) C.RustBuffer {
	return LowerIntoRustBuffer[*SegmentFilterCallbackError](c, value)
}

func (c FfiConverterSegmentFilterCallbackError) LowerExternal(value *SegmentFilterCallbackError) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[*SegmentFilterCallbackError](c, value))
}

func (c FfiConverterSegmentFilterCallbackError) Read(reader io.Reader) *SegmentFilterCallbackError {
	errorID := readUint32(reader)

	switch errorID {
	case 1:
		return &SegmentFilterCallbackError{&SegmentFilterCallbackErrorFailed{
			Message: FfiConverterStringINSTANCE.Read(reader),
		}}
	default:
		panic(fmt.Sprintf("Unknown error code %d in FfiConverterSegmentFilterCallbackError.Read()", errorID))
	}
}

func (c FfiConverterSegmentFilterCallbackError) Write(writer io.Writer, value *SegmentFilterCallbackError) {
	switch variantValue := value.err.(type) {
	case *SegmentFilterCallbackErrorFailed:
		writeInt32(writer, 1)
		FfiConverterStringINSTANCE.Write(writer, variantValue.Message)
	default:
		_ = variantValue
		panic(fmt.Sprintf("invalid error value `%v` in FfiConverterSegmentFilterCallbackError.Write", value))
	}
}

type FfiDestroyerSegmentFilterCallbackError struct{}

func (_ FfiDestroyerSegmentFilterCallbackError) Destroy(value *SegmentFilterCallbackError) {
	switch variantValue := value.err.(type) {
	case SegmentFilterCallbackErrorFailed:
		variantValue.destroy()
	default:
		_ = variantValue
		panic(fmt.Sprintf("invalid error value `%v` in FfiDestroyerSegmentFilterCallbackError.Destroy", value))
	}
}

// Compaction input source identifier.
type SourceId interface {
	Destroy()
}

// Existing sorted run ID.
type SourceIdSortedRun struct {
	Field0 uint32
}

func (e SourceIdSortedRun) Destroy() {
	FfiDestroyerUint32{}.Destroy(e.Field0)
}

// L0 SST view ULID string.
type SourceIdSstView struct {
	Field0 string
}

func (e SourceIdSstView) Destroy() {
	FfiDestroyerString{}.Destroy(e.Field0)
}

type FfiConverterSourceId struct{}

var FfiConverterSourceIdINSTANCE = FfiConverterSourceId{}

func (c FfiConverterSourceId) Lift(rb RustBufferI) SourceId {
	return LiftFromRustBuffer[SourceId](c, rb)
}

func (c FfiConverterSourceId) Lower(value SourceId) C.RustBuffer {
	return LowerIntoRustBuffer[SourceId](c, value)
}

func (c FfiConverterSourceId) LowerExternal(value SourceId) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[SourceId](c, value))
}
func (FfiConverterSourceId) Read(reader io.Reader) SourceId {
	id := readInt32(reader)
	switch id {
	case 1:
		return SourceIdSortedRun{
			FfiConverterUint32INSTANCE.Read(reader),
		}
	case 2:
		return SourceIdSstView{
			FfiConverterStringINSTANCE.Read(reader),
		}
	default:
		panic(fmt.Sprintf("invalid enum value %v in FfiConverterSourceId.Read()", id))
	}
}

func (FfiConverterSourceId) Write(writer io.Writer, value SourceId) {
	switch variant_value := value.(type) {
	case SourceIdSortedRun:
		writeInt32(writer, 1)
		FfiConverterUint32INSTANCE.Write(writer, variant_value.Field0)
	case SourceIdSstView:
		writeInt32(writer, 2)
		FfiConverterStringINSTANCE.Write(writer, variant_value.Field0)
	default:
		_ = variant_value
		panic(fmt.Sprintf("invalid enum value `%v` in FfiConverterSourceId.Write", value))
	}
}

type FfiDestroyerSourceId struct{}

func (_ FfiDestroyerSourceId) Destroy(value SourceId) {
	value.Destroy()
}

// Block size used for newly written SSTable blocks.
type SstBlockSize uint

const (
	// 1 KiB blocks.
	SstBlockSizeBlock1Kib SstBlockSize = 1
	// 2 KiB blocks.
	SstBlockSizeBlock2Kib SstBlockSize = 2
	// 4 KiB blocks.
	SstBlockSizeBlock4Kib SstBlockSize = 3
	// 8 KiB blocks.
	SstBlockSizeBlock8Kib SstBlockSize = 4
	// 16 KiB blocks.
	SstBlockSizeBlock16Kib SstBlockSize = 5
	// 32 KiB blocks.
	SstBlockSizeBlock32Kib SstBlockSize = 6
	// 64 KiB blocks.
	SstBlockSizeBlock64Kib SstBlockSize = 7
)

type FfiConverterSstBlockSize struct{}

var FfiConverterSstBlockSizeINSTANCE = FfiConverterSstBlockSize{}

func (c FfiConverterSstBlockSize) Lift(rb RustBufferI) SstBlockSize {
	return LiftFromRustBuffer[SstBlockSize](c, rb)
}

func (c FfiConverterSstBlockSize) Lower(value SstBlockSize) C.RustBuffer {
	return LowerIntoRustBuffer[SstBlockSize](c, value)
}

func (c FfiConverterSstBlockSize) LowerExternal(value SstBlockSize) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[SstBlockSize](c, value))
}
func (FfiConverterSstBlockSize) Read(reader io.Reader) SstBlockSize {
	id := readInt32(reader)
	return SstBlockSize(id)
}

func (FfiConverterSstBlockSize) Write(writer io.Writer, value SstBlockSize) {
	writeInt32(writer, int32(value))
}

type FfiDestroyerSstBlockSize struct{}

func (_ FfiDestroyerSstBlockSize) Destroy(value SstBlockSize) {
}

// Physical SSTable type.
type SstType uint

const (
	SstTypeCompacted SstType = 1
	SstTypeWal       SstType = 2
)

type FfiConverterSstType struct{}

var FfiConverterSstTypeINSTANCE = FfiConverterSstType{}

func (c FfiConverterSstType) Lift(rb RustBufferI) SstType {
	return LiftFromRustBuffer[SstType](c, rb)
}

func (c FfiConverterSstType) Lower(value SstType) C.RustBuffer {
	return LowerIntoRustBuffer[SstType](c, value)
}

func (c FfiConverterSstType) LowerExternal(value SstType) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[SstType](c, value))
}
func (FfiConverterSstType) Read(reader io.Reader) SstType {
	id := readInt32(reader)
	return SstType(id)
}

func (FfiConverterSstType) Write(writer io.Writer, value SstType) {
	writeInt32(writer, int32(value))
}

type FfiDestroyerSstType struct{}

func (_ FfiDestroyerSstType) Destroy(value SstType) {
}

// Time-to-live policy applied to an inserted value or merge operand.
type Ttl interface {
	Destroy()
}

// Use the database default TTL.
type TtlDefault struct {
}

func (e TtlDefault) Destroy() {
}

// Store the value without expiration.
type TtlNoExpiry struct {
}

func (e TtlNoExpiry) Destroy() {
}

// Expire the value after the given number of milliseconds.
type TtlExpireAfterMillis struct {
	Field0 uint64
}

func (e TtlExpireAfterMillis) Destroy() {
	FfiDestroyerUint64{}.Destroy(e.Field0)
}

// Expire the value at the given Unix timestamp in milliseconds.
type TtlExpireAtMillis struct {
	Field0 int64
}

func (e TtlExpireAtMillis) Destroy() {
	FfiDestroyerInt64{}.Destroy(e.Field0)
}

type FfiConverterTtl struct{}

var FfiConverterTtlINSTANCE = FfiConverterTtl{}

func (c FfiConverterTtl) Lift(rb RustBufferI) Ttl {
	return LiftFromRustBuffer[Ttl](c, rb)
}

func (c FfiConverterTtl) Lower(value Ttl) C.RustBuffer {
	return LowerIntoRustBuffer[Ttl](c, value)
}

func (c FfiConverterTtl) LowerExternal(value Ttl) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[Ttl](c, value))
}
func (FfiConverterTtl) Read(reader io.Reader) Ttl {
	id := readInt32(reader)
	switch id {
	case 1:
		return TtlDefault{}
	case 2:
		return TtlNoExpiry{}
	case 3:
		return TtlExpireAfterMillis{
			FfiConverterUint64INSTANCE.Read(reader),
		}
	case 4:
		return TtlExpireAtMillis{
			FfiConverterInt64INSTANCE.Read(reader),
		}
	default:
		panic(fmt.Sprintf("invalid enum value %v in FfiConverterTtl.Read()", id))
	}
}

func (FfiConverterTtl) Write(writer io.Writer, value Ttl) {
	switch variant_value := value.(type) {
	case TtlDefault:
		writeInt32(writer, 1)
	case TtlNoExpiry:
		writeInt32(writer, 2)
	case TtlExpireAfterMillis:
		writeInt32(writer, 3)
		FfiConverterUint64INSTANCE.Write(writer, variant_value.Field0)
	case TtlExpireAtMillis:
		writeInt32(writer, 4)
		FfiConverterInt64INSTANCE.Write(writer, variant_value.Field0)
	default:
		_ = variant_value
		panic(fmt.Sprintf("invalid enum value `%v` in FfiConverterTtl.Write", value))
	}
}

type FfiDestroyerTtl struct{}

func (_ FfiDestroyerTtl) Destroy(value Ttl) {
	value.Destroy()
}

// One operation applied by [`crate::WriteBatch::extend`].
type WriteOp interface {
	Destroy()
}

// Inserts or overwrites `key` with `val`.
//
// The field is not named `value` because uniffi-bindgen-java 0.4.1 then generates Java that
// does not compile.
type WriteOpPut struct {
	Key     []byte
	Val     []byte
	Options *PutOptions
}

func (e WriteOpPut) Destroy() {
	FfiDestroyerBytes{}.Destroy(e.Key)
	FfiDestroyerBytes{}.Destroy(e.Val)
	FfiDestroyerOptionalPutOptions{}.Destroy(e.Options)
}

// Deletes `key`.
type WriteOpDelete struct {
	Key []byte
}

func (e WriteOpDelete) Destroy() {
	FfiDestroyerBytes{}.Destroy(e.Key)
}

// Appends a merge operand for `key`.
type WriteOpMerge struct {
	Key     []byte
	Operand []byte
	Options *MergeOptions
}

func (e WriteOpMerge) Destroy() {
	FfiDestroyerBytes{}.Destroy(e.Key)
	FfiDestroyerBytes{}.Destroy(e.Operand)
	FfiDestroyerOptionalMergeOptions{}.Destroy(e.Options)
}

type FfiConverterWriteOp struct{}

var FfiConverterWriteOpINSTANCE = FfiConverterWriteOp{}

func (c FfiConverterWriteOp) Lift(rb RustBufferI) WriteOp {
	return LiftFromRustBuffer[WriteOp](c, rb)
}

func (c FfiConverterWriteOp) Lower(value WriteOp) C.RustBuffer {
	return LowerIntoRustBuffer[WriteOp](c, value)
}

func (c FfiConverterWriteOp) LowerExternal(value WriteOp) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[WriteOp](c, value))
}
func (FfiConverterWriteOp) Read(reader io.Reader) WriteOp {
	id := readInt32(reader)
	switch id {
	case 1:
		return WriteOpPut{
			FfiConverterBytesINSTANCE.Read(reader),
			FfiConverterBytesINSTANCE.Read(reader),
			FfiConverterOptionalPutOptionsINSTANCE.Read(reader),
		}
	case 2:
		return WriteOpDelete{
			FfiConverterBytesINSTANCE.Read(reader),
		}
	case 3:
		return WriteOpMerge{
			FfiConverterBytesINSTANCE.Read(reader),
			FfiConverterBytesINSTANCE.Read(reader),
			FfiConverterOptionalMergeOptionsINSTANCE.Read(reader),
		}
	default:
		panic(fmt.Sprintf("invalid enum value %v in FfiConverterWriteOp.Read()", id))
	}
}

func (FfiConverterWriteOp) Write(writer io.Writer, value WriteOp) {
	switch variant_value := value.(type) {
	case WriteOpPut:
		writeInt32(writer, 1)
		FfiConverterBytesINSTANCE.Write(writer, variant_value.Key)
		FfiConverterBytesINSTANCE.Write(writer, variant_value.Val)
		FfiConverterOptionalPutOptionsINSTANCE.Write(writer, variant_value.Options)
	case WriteOpDelete:
		writeInt32(writer, 2)
		FfiConverterBytesINSTANCE.Write(writer, variant_value.Key)
	case WriteOpMerge:
		writeInt32(writer, 3)
		FfiConverterBytesINSTANCE.Write(writer, variant_value.Key)
		FfiConverterBytesINSTANCE.Write(writer, variant_value.Operand)
		FfiConverterOptionalMergeOptionsINSTANCE.Write(writer, variant_value.Options)
	default:
		_ = variant_value
		panic(fmt.Sprintf("invalid enum value `%v` in FfiConverterWriteOp.Write", value))
	}
}

type FfiDestroyerWriteOp struct{}

func (_ FfiDestroyerWriteOp) Destroy(value WriteOp) {
	value.Destroy()
}

type FfiConverterOptionalUint32 struct{}

var FfiConverterOptionalUint32INSTANCE = FfiConverterOptionalUint32{}

func (c FfiConverterOptionalUint32) Lift(rb RustBufferI) *uint32 {
	return LiftFromRustBuffer[*uint32](c, rb)
}

func (_ FfiConverterOptionalUint32) Read(reader io.Reader) *uint32 {
	if readInt8(reader) == 0 {
		return nil
	}
	temp := FfiConverterUint32INSTANCE.Read(reader)
	return &temp
}

func (c FfiConverterOptionalUint32) Lower(value *uint32) C.RustBuffer {
	return LowerIntoRustBuffer[*uint32](c, value)
}

func (c FfiConverterOptionalUint32) LowerExternal(value *uint32) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[*uint32](c, value))
}

func (_ FfiConverterOptionalUint32) Write(writer io.Writer, value *uint32) {
	if value == nil {
		writeInt8(writer, 0)
	} else {
		writeInt8(writer, 1)
		FfiConverterUint32INSTANCE.Write(writer, *value)
	}
}

type FfiDestroyerOptionalUint32 struct{}

func (_ FfiDestroyerOptionalUint32) Destroy(value *uint32) {
	if value != nil {
		FfiDestroyerUint32{}.Destroy(*value)
	}
}

type FfiConverterOptionalUint64 struct{}

var FfiConverterOptionalUint64INSTANCE = FfiConverterOptionalUint64{}

func (c FfiConverterOptionalUint64) Lift(rb RustBufferI) *uint64 {
	return LiftFromRustBuffer[*uint64](c, rb)
}

func (_ FfiConverterOptionalUint64) Read(reader io.Reader) *uint64 {
	if readInt8(reader) == 0 {
		return nil
	}
	temp := FfiConverterUint64INSTANCE.Read(reader)
	return &temp
}

func (c FfiConverterOptionalUint64) Lower(value *uint64) C.RustBuffer {
	return LowerIntoRustBuffer[*uint64](c, value)
}

func (c FfiConverterOptionalUint64) LowerExternal(value *uint64) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[*uint64](c, value))
}

func (_ FfiConverterOptionalUint64) Write(writer io.Writer, value *uint64) {
	if value == nil {
		writeInt8(writer, 0)
	} else {
		writeInt8(writer, 1)
		FfiConverterUint64INSTANCE.Write(writer, *value)
	}
}

type FfiDestroyerOptionalUint64 struct{}

func (_ FfiDestroyerOptionalUint64) Destroy(value *uint64) {
	if value != nil {
		FfiDestroyerUint64{}.Destroy(*value)
	}
}

type FfiConverterOptionalInt64 struct{}

var FfiConverterOptionalInt64INSTANCE = FfiConverterOptionalInt64{}

func (c FfiConverterOptionalInt64) Lift(rb RustBufferI) *int64 {
	return LiftFromRustBuffer[*int64](c, rb)
}

func (_ FfiConverterOptionalInt64) Read(reader io.Reader) *int64 {
	if readInt8(reader) == 0 {
		return nil
	}
	temp := FfiConverterInt64INSTANCE.Read(reader)
	return &temp
}

func (c FfiConverterOptionalInt64) Lower(value *int64) C.RustBuffer {
	return LowerIntoRustBuffer[*int64](c, value)
}

func (c FfiConverterOptionalInt64) LowerExternal(value *int64) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[*int64](c, value))
}

func (_ FfiConverterOptionalInt64) Write(writer io.Writer, value *int64) {
	if value == nil {
		writeInt8(writer, 0)
	} else {
		writeInt8(writer, 1)
		FfiConverterInt64INSTANCE.Write(writer, *value)
	}
}

type FfiDestroyerOptionalInt64 struct{}

func (_ FfiDestroyerOptionalInt64) Destroy(value *int64) {
	if value != nil {
		FfiDestroyerInt64{}.Destroy(*value)
	}
}

type FfiConverterOptionalString struct{}

var FfiConverterOptionalStringINSTANCE = FfiConverterOptionalString{}

func (c FfiConverterOptionalString) Lift(rb RustBufferI) *string {
	return LiftFromRustBuffer[*string](c, rb)
}

func (_ FfiConverterOptionalString) Read(reader io.Reader) *string {
	if readInt8(reader) == 0 {
		return nil
	}
	temp := FfiConverterStringINSTANCE.Read(reader)
	return &temp
}

func (c FfiConverterOptionalString) Lower(value *string) C.RustBuffer {
	return LowerIntoRustBuffer[*string](c, value)
}

func (c FfiConverterOptionalString) LowerExternal(value *string) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[*string](c, value))
}

func (_ FfiConverterOptionalString) Write(writer io.Writer, value *string) {
	if value == nil {
		writeInt8(writer, 0)
	} else {
		writeInt8(writer, 1)
		FfiConverterStringINSTANCE.Write(writer, *value)
	}
}

type FfiDestroyerOptionalString struct{}

func (_ FfiDestroyerOptionalString) Destroy(value *string) {
	if value != nil {
		FfiDestroyerString{}.Destroy(*value)
	}
}

type FfiConverterOptionalBytes struct{}

var FfiConverterOptionalBytesINSTANCE = FfiConverterOptionalBytes{}

func (c FfiConverterOptionalBytes) Lift(rb RustBufferI) *[]byte {
	return LiftFromRustBuffer[*[]byte](c, rb)
}

func (_ FfiConverterOptionalBytes) Read(reader io.Reader) *[]byte {
	if readInt8(reader) == 0 {
		return nil
	}
	temp := FfiConverterBytesINSTANCE.Read(reader)
	return &temp
}

func (c FfiConverterOptionalBytes) Lower(value *[]byte) C.RustBuffer {
	return LowerIntoRustBuffer[*[]byte](c, value)
}

func (c FfiConverterOptionalBytes) LowerExternal(value *[]byte) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[*[]byte](c, value))
}

func (_ FfiConverterOptionalBytes) Write(writer io.Writer, value *[]byte) {
	if value == nil {
		writeInt8(writer, 0)
	} else {
		writeInt8(writer, 1)
		FfiConverterBytesINSTANCE.Write(writer, *value)
	}
}

type FfiDestroyerOptionalBytes struct{}

func (_ FfiDestroyerOptionalBytes) Destroy(value *[]byte) {
	if value != nil {
		FfiDestroyerBytes{}.Destroy(*value)
	}
}

type FfiConverterOptionalLogCallback struct{}

var FfiConverterOptionalLogCallbackINSTANCE = FfiConverterOptionalLogCallback{}

func (c FfiConverterOptionalLogCallback) Lift(rb RustBufferI) *LogCallback {
	return LiftFromRustBuffer[*LogCallback](c, rb)
}

func (_ FfiConverterOptionalLogCallback) Read(reader io.Reader) *LogCallback {
	if readInt8(reader) == 0 {
		return nil
	}
	temp := FfiConverterLogCallbackINSTANCE.Read(reader)
	return &temp
}

func (c FfiConverterOptionalLogCallback) Lower(value *LogCallback) C.RustBuffer {
	return LowerIntoRustBuffer[*LogCallback](c, value)
}

func (c FfiConverterOptionalLogCallback) LowerExternal(value *LogCallback) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[*LogCallback](c, value))
}

func (_ FfiConverterOptionalLogCallback) Write(writer io.Writer, value *LogCallback) {
	if value == nil {
		writeInt8(writer, 0)
	} else {
		writeInt8(writer, 1)
		FfiConverterLogCallbackINSTANCE.Write(writer, *value)
	}
}

type FfiDestroyerOptionalLogCallback struct{}

func (_ FfiDestroyerOptionalLogCallback) Destroy(value *LogCallback) {
	if value != nil {
		FfiDestroyerLogCallback{}.Destroy(*value)
	}
}

type FfiConverterOptionalPrefixExtractor struct{}

var FfiConverterOptionalPrefixExtractorINSTANCE = FfiConverterOptionalPrefixExtractor{}

func (c FfiConverterOptionalPrefixExtractor) Lift(rb RustBufferI) *PrefixExtractor {
	return LiftFromRustBuffer[*PrefixExtractor](c, rb)
}

func (_ FfiConverterOptionalPrefixExtractor) Read(reader io.Reader) *PrefixExtractor {
	if readInt8(reader) == 0 {
		return nil
	}
	temp := FfiConverterPrefixExtractorINSTANCE.Read(reader)
	return &temp
}

func (c FfiConverterOptionalPrefixExtractor) Lower(value *PrefixExtractor) C.RustBuffer {
	return LowerIntoRustBuffer[*PrefixExtractor](c, value)
}

func (c FfiConverterOptionalPrefixExtractor) LowerExternal(value *PrefixExtractor) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[*PrefixExtractor](c, value))
}

func (_ FfiConverterOptionalPrefixExtractor) Write(writer io.Writer, value *PrefixExtractor) {
	if value == nil {
		writeInt8(writer, 0)
	} else {
		writeInt8(writer, 1)
		FfiConverterPrefixExtractorINSTANCE.Write(writer, *value)
	}
}

type FfiDestroyerOptionalPrefixExtractor struct{}

func (_ FfiDestroyerOptionalPrefixExtractor) Destroy(value *PrefixExtractor) {
	if value != nil {
		FfiDestroyerPrefixExtractor{}.Destroy(*value)
	}
}

type FfiConverterOptionalWriteHandle struct{}

var FfiConverterOptionalWriteHandleINSTANCE = FfiConverterOptionalWriteHandle{}

func (c FfiConverterOptionalWriteHandle) Lift(rb RustBufferI) **WriteHandle {
	return LiftFromRustBuffer[**WriteHandle](c, rb)
}

func (_ FfiConverterOptionalWriteHandle) Read(reader io.Reader) **WriteHandle {
	if readInt8(reader) == 0 {
		return nil
	}
	temp := FfiConverterWriteHandleINSTANCE.Read(reader)
	return &temp
}

func (c FfiConverterOptionalWriteHandle) Lower(value **WriteHandle) C.RustBuffer {
	return LowerIntoRustBuffer[**WriteHandle](c, value)
}

func (c FfiConverterOptionalWriteHandle) LowerExternal(value **WriteHandle) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[**WriteHandle](c, value))
}

func (_ FfiConverterOptionalWriteHandle) Write(writer io.Writer, value **WriteHandle) {
	if value == nil {
		writeInt8(writer, 0)
	} else {
		writeInt8(writer, 1)
		FfiConverterWriteHandleINSTANCE.Write(writer, *value)
	}
}

type FfiDestroyerOptionalWriteHandle struct{}

func (_ FfiDestroyerOptionalWriteHandle) Destroy(value **WriteHandle) {
	if value != nil {
		FfiDestroyerWriteHandle{}.Destroy(*value)
	}
}

type FfiConverterOptionalCompaction struct{}

var FfiConverterOptionalCompactionINSTANCE = FfiConverterOptionalCompaction{}

func (c FfiConverterOptionalCompaction) Lift(rb RustBufferI) *Compaction {
	return LiftFromRustBuffer[*Compaction](c, rb)
}

func (_ FfiConverterOptionalCompaction) Read(reader io.Reader) *Compaction {
	if readInt8(reader) == 0 {
		return nil
	}
	temp := FfiConverterCompactionINSTANCE.Read(reader)
	return &temp
}

func (c FfiConverterOptionalCompaction) Lower(value *Compaction) C.RustBuffer {
	return LowerIntoRustBuffer[*Compaction](c, value)
}

func (c FfiConverterOptionalCompaction) LowerExternal(value *Compaction) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[*Compaction](c, value))
}

func (_ FfiConverterOptionalCompaction) Write(writer io.Writer, value *Compaction) {
	if value == nil {
		writeInt8(writer, 0)
	} else {
		writeInt8(writer, 1)
		FfiConverterCompactionINSTANCE.Write(writer, *value)
	}
}

type FfiDestroyerOptionalCompaction struct{}

func (_ FfiDestroyerOptionalCompaction) Destroy(value *Compaction) {
	if value != nil {
		FfiDestroyerCompaction{}.Destroy(*value)
	}
}

type FfiConverterOptionalCompactionWorkerOptions struct{}

var FfiConverterOptionalCompactionWorkerOptionsINSTANCE = FfiConverterOptionalCompactionWorkerOptions{}

func (c FfiConverterOptionalCompactionWorkerOptions) Lift(rb RustBufferI) *CompactionWorkerOptions {
	return LiftFromRustBuffer[*CompactionWorkerOptions](c, rb)
}

func (_ FfiConverterOptionalCompactionWorkerOptions) Read(reader io.Reader) *CompactionWorkerOptions {
	if readInt8(reader) == 0 {
		return nil
	}
	temp := FfiConverterCompactionWorkerOptionsINSTANCE.Read(reader)
	return &temp
}

func (c FfiConverterOptionalCompactionWorkerOptions) Lower(value *CompactionWorkerOptions) C.RustBuffer {
	return LowerIntoRustBuffer[*CompactionWorkerOptions](c, value)
}

func (c FfiConverterOptionalCompactionWorkerOptions) LowerExternal(value *CompactionWorkerOptions) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[*CompactionWorkerOptions](c, value))
}

func (_ FfiConverterOptionalCompactionWorkerOptions) Write(writer io.Writer, value *CompactionWorkerOptions) {
	if value == nil {
		writeInt8(writer, 0)
	} else {
		writeInt8(writer, 1)
		FfiConverterCompactionWorkerOptionsINSTANCE.Write(writer, *value)
	}
}

type FfiDestroyerOptionalCompactionWorkerOptions struct{}

func (_ FfiDestroyerOptionalCompactionWorkerOptions) Destroy(value *CompactionWorkerOptions) {
	if value != nil {
		FfiDestroyerCompactionWorkerOptions{}.Destroy(*value)
	}
}

type FfiConverterOptionalCompactorOptions struct{}

var FfiConverterOptionalCompactorOptionsINSTANCE = FfiConverterOptionalCompactorOptions{}

func (c FfiConverterOptionalCompactorOptions) Lift(rb RustBufferI) *CompactorOptions {
	return LiftFromRustBuffer[*CompactorOptions](c, rb)
}

func (_ FfiConverterOptionalCompactorOptions) Read(reader io.Reader) *CompactorOptions {
	if readInt8(reader) == 0 {
		return nil
	}
	temp := FfiConverterCompactorOptionsINSTANCE.Read(reader)
	return &temp
}

func (c FfiConverterOptionalCompactorOptions) Lower(value *CompactorOptions) C.RustBuffer {
	return LowerIntoRustBuffer[*CompactorOptions](c, value)
}

func (c FfiConverterOptionalCompactorOptions) LowerExternal(value *CompactorOptions) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[*CompactorOptions](c, value))
}

func (_ FfiConverterOptionalCompactorOptions) Write(writer io.Writer, value *CompactorOptions) {
	if value == nil {
		writeInt8(writer, 0)
	} else {
		writeInt8(writer, 1)
		FfiConverterCompactorOptionsINSTANCE.Write(writer, *value)
	}
}

type FfiDestroyerOptionalCompactorOptions struct{}

func (_ FfiDestroyerOptionalCompactorOptions) Destroy(value *CompactorOptions) {
	if value != nil {
		FfiDestroyerCompactorOptions{}.Destroy(*value)
	}
}

type FfiConverterOptionalDbStatus struct{}

var FfiConverterOptionalDbStatusINSTANCE = FfiConverterOptionalDbStatus{}

func (c FfiConverterOptionalDbStatus) Lift(rb RustBufferI) *DbStatus {
	return LiftFromRustBuffer[*DbStatus](c, rb)
}

func (_ FfiConverterOptionalDbStatus) Read(reader io.Reader) *DbStatus {
	if readInt8(reader) == 0 {
		return nil
	}
	temp := FfiConverterDbStatusINSTANCE.Read(reader)
	return &temp
}

func (c FfiConverterOptionalDbStatus) Lower(value *DbStatus) C.RustBuffer {
	return LowerIntoRustBuffer[*DbStatus](c, value)
}

func (c FfiConverterOptionalDbStatus) LowerExternal(value *DbStatus) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[*DbStatus](c, value))
}

func (_ FfiConverterOptionalDbStatus) Write(writer io.Writer, value *DbStatus) {
	if value == nil {
		writeInt8(writer, 0)
	} else {
		writeInt8(writer, 1)
		FfiConverterDbStatusINSTANCE.Write(writer, *value)
	}
}

type FfiDestroyerOptionalDbStatus struct{}

func (_ FfiDestroyerOptionalDbStatus) Destroy(value *DbStatus) {
	if value != nil {
		FfiDestroyerDbStatus{}.Destroy(*value)
	}
}

type FfiConverterOptionalGarbageCollectorDirectoryOptions struct{}

var FfiConverterOptionalGarbageCollectorDirectoryOptionsINSTANCE = FfiConverterOptionalGarbageCollectorDirectoryOptions{}

func (c FfiConverterOptionalGarbageCollectorDirectoryOptions) Lift(rb RustBufferI) *GarbageCollectorDirectoryOptions {
	return LiftFromRustBuffer[*GarbageCollectorDirectoryOptions](c, rb)
}

func (_ FfiConverterOptionalGarbageCollectorDirectoryOptions) Read(reader io.Reader) *GarbageCollectorDirectoryOptions {
	if readInt8(reader) == 0 {
		return nil
	}
	temp := FfiConverterGarbageCollectorDirectoryOptionsINSTANCE.Read(reader)
	return &temp
}

func (c FfiConverterOptionalGarbageCollectorDirectoryOptions) Lower(value *GarbageCollectorDirectoryOptions) C.RustBuffer {
	return LowerIntoRustBuffer[*GarbageCollectorDirectoryOptions](c, value)
}

func (c FfiConverterOptionalGarbageCollectorDirectoryOptions) LowerExternal(value *GarbageCollectorDirectoryOptions) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[*GarbageCollectorDirectoryOptions](c, value))
}

func (_ FfiConverterOptionalGarbageCollectorDirectoryOptions) Write(writer io.Writer, value *GarbageCollectorDirectoryOptions) {
	if value == nil {
		writeInt8(writer, 0)
	} else {
		writeInt8(writer, 1)
		FfiConverterGarbageCollectorDirectoryOptionsINSTANCE.Write(writer, *value)
	}
}

type FfiDestroyerOptionalGarbageCollectorDirectoryOptions struct{}

func (_ FfiDestroyerOptionalGarbageCollectorDirectoryOptions) Destroy(value *GarbageCollectorDirectoryOptions) {
	if value != nil {
		FfiDestroyerGarbageCollectorDirectoryOptions{}.Destroy(*value)
	}
}

type FfiConverterOptionalGarbageCollectorOptions struct{}

var FfiConverterOptionalGarbageCollectorOptionsINSTANCE = FfiConverterOptionalGarbageCollectorOptions{}

func (c FfiConverterOptionalGarbageCollectorOptions) Lift(rb RustBufferI) *GarbageCollectorOptions {
	return LiftFromRustBuffer[*GarbageCollectorOptions](c, rb)
}

func (_ FfiConverterOptionalGarbageCollectorOptions) Read(reader io.Reader) *GarbageCollectorOptions {
	if readInt8(reader) == 0 {
		return nil
	}
	temp := FfiConverterGarbageCollectorOptionsINSTANCE.Read(reader)
	return &temp
}

func (c FfiConverterOptionalGarbageCollectorOptions) Lower(value *GarbageCollectorOptions) C.RustBuffer {
	return LowerIntoRustBuffer[*GarbageCollectorOptions](c, value)
}

func (c FfiConverterOptionalGarbageCollectorOptions) LowerExternal(value *GarbageCollectorOptions) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[*GarbageCollectorOptions](c, value))
}

func (_ FfiConverterOptionalGarbageCollectorOptions) Write(writer io.Writer, value *GarbageCollectorOptions) {
	if value == nil {
		writeInt8(writer, 0)
	} else {
		writeInt8(writer, 1)
		FfiConverterGarbageCollectorOptionsINSTANCE.Write(writer, *value)
	}
}

type FfiDestroyerOptionalGarbageCollectorOptions struct{}

func (_ FfiDestroyerOptionalGarbageCollectorOptions) Destroy(value *GarbageCollectorOptions) {
	if value != nil {
		FfiDestroyerGarbageCollectorOptions{}.Destroy(*value)
	}
}

type FfiConverterOptionalGarbageCollectorScheduleOptions struct{}

var FfiConverterOptionalGarbageCollectorScheduleOptionsINSTANCE = FfiConverterOptionalGarbageCollectorScheduleOptions{}

func (c FfiConverterOptionalGarbageCollectorScheduleOptions) Lift(rb RustBufferI) *GarbageCollectorScheduleOptions {
	return LiftFromRustBuffer[*GarbageCollectorScheduleOptions](c, rb)
}

func (_ FfiConverterOptionalGarbageCollectorScheduleOptions) Read(reader io.Reader) *GarbageCollectorScheduleOptions {
	if readInt8(reader) == 0 {
		return nil
	}
	temp := FfiConverterGarbageCollectorScheduleOptionsINSTANCE.Read(reader)
	return &temp
}

func (c FfiConverterOptionalGarbageCollectorScheduleOptions) Lower(value *GarbageCollectorScheduleOptions) C.RustBuffer {
	return LowerIntoRustBuffer[*GarbageCollectorScheduleOptions](c, value)
}

func (c FfiConverterOptionalGarbageCollectorScheduleOptions) LowerExternal(value *GarbageCollectorScheduleOptions) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[*GarbageCollectorScheduleOptions](c, value))
}

func (_ FfiConverterOptionalGarbageCollectorScheduleOptions) Write(writer io.Writer, value *GarbageCollectorScheduleOptions) {
	if value == nil {
		writeInt8(writer, 0)
	} else {
		writeInt8(writer, 1)
		FfiConverterGarbageCollectorScheduleOptionsINSTANCE.Write(writer, *value)
	}
}

type FfiDestroyerOptionalGarbageCollectorScheduleOptions struct{}

func (_ FfiDestroyerOptionalGarbageCollectorScheduleOptions) Destroy(value *GarbageCollectorScheduleOptions) {
	if value != nil {
		FfiDestroyerGarbageCollectorScheduleOptions{}.Destroy(*value)
	}
}

type FfiConverterOptionalKeyRange struct{}

var FfiConverterOptionalKeyRangeINSTANCE = FfiConverterOptionalKeyRange{}

func (c FfiConverterOptionalKeyRange) Lift(rb RustBufferI) *KeyRange {
	return LiftFromRustBuffer[*KeyRange](c, rb)
}

func (_ FfiConverterOptionalKeyRange) Read(reader io.Reader) *KeyRange {
	if readInt8(reader) == 0 {
		return nil
	}
	temp := FfiConverterKeyRangeINSTANCE.Read(reader)
	return &temp
}

func (c FfiConverterOptionalKeyRange) Lower(value *KeyRange) C.RustBuffer {
	return LowerIntoRustBuffer[*KeyRange](c, value)
}

func (c FfiConverterOptionalKeyRange) LowerExternal(value *KeyRange) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[*KeyRange](c, value))
}

func (_ FfiConverterOptionalKeyRange) Write(writer io.Writer, value *KeyRange) {
	if value == nil {
		writeInt8(writer, 0)
	} else {
		writeInt8(writer, 1)
		FfiConverterKeyRangeINSTANCE.Write(writer, *value)
	}
}

type FfiDestroyerOptionalKeyRange struct{}

func (_ FfiDestroyerOptionalKeyRange) Destroy(value *KeyRange) {
	if value != nil {
		FfiDestroyerKeyRange{}.Destroy(*value)
	}
}

type FfiConverterOptionalKeyValue struct{}

var FfiConverterOptionalKeyValueINSTANCE = FfiConverterOptionalKeyValue{}

func (c FfiConverterOptionalKeyValue) Lift(rb RustBufferI) *KeyValue {
	return LiftFromRustBuffer[*KeyValue](c, rb)
}

func (_ FfiConverterOptionalKeyValue) Read(reader io.Reader) *KeyValue {
	if readInt8(reader) == 0 {
		return nil
	}
	temp := FfiConverterKeyValueINSTANCE.Read(reader)
	return &temp
}

func (c FfiConverterOptionalKeyValue) Lower(value *KeyValue) C.RustBuffer {
	return LowerIntoRustBuffer[*KeyValue](c, value)
}

func (c FfiConverterOptionalKeyValue) LowerExternal(value *KeyValue) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[*KeyValue](c, value))
}

func (_ FfiConverterOptionalKeyValue) Write(writer io.Writer, value *KeyValue) {
	if value == nil {
		writeInt8(writer, 0)
	} else {
		writeInt8(writer, 1)
		FfiConverterKeyValueINSTANCE.Write(writer, *value)
	}
}

type FfiDestroyerOptionalKeyValue struct{}

func (_ FfiDestroyerOptionalKeyValue) Destroy(value *KeyValue) {
	if value != nil {
		FfiDestroyerKeyValue{}.Destroy(*value)
	}
}

type FfiConverterOptionalMergeOptions struct{}

var FfiConverterOptionalMergeOptionsINSTANCE = FfiConverterOptionalMergeOptions{}

func (c FfiConverterOptionalMergeOptions) Lift(rb RustBufferI) *MergeOptions {
	return LiftFromRustBuffer[*MergeOptions](c, rb)
}

func (_ FfiConverterOptionalMergeOptions) Read(reader io.Reader) *MergeOptions {
	if readInt8(reader) == 0 {
		return nil
	}
	temp := FfiConverterMergeOptionsINSTANCE.Read(reader)
	return &temp
}

func (c FfiConverterOptionalMergeOptions) Lower(value *MergeOptions) C.RustBuffer {
	return LowerIntoRustBuffer[*MergeOptions](c, value)
}

func (c FfiConverterOptionalMergeOptions) LowerExternal(value *MergeOptions) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[*MergeOptions](c, value))
}

func (_ FfiConverterOptionalMergeOptions) Write(writer io.Writer, value *MergeOptions) {
	if value == nil {
		writeInt8(writer, 0)
	} else {
		writeInt8(writer, 1)
		FfiConverterMergeOptionsINSTANCE.Write(writer, *value)
	}
}

type FfiDestroyerOptionalMergeOptions struct{}

func (_ FfiDestroyerOptionalMergeOptions) Destroy(value *MergeOptions) {
	if value != nil {
		FfiDestroyerMergeOptions{}.Destroy(*value)
	}
}

type FfiConverterOptionalMetric struct{}

var FfiConverterOptionalMetricINSTANCE = FfiConverterOptionalMetric{}

func (c FfiConverterOptionalMetric) Lift(rb RustBufferI) *Metric {
	return LiftFromRustBuffer[*Metric](c, rb)
}

func (_ FfiConverterOptionalMetric) Read(reader io.Reader) *Metric {
	if readInt8(reader) == 0 {
		return nil
	}
	temp := FfiConverterMetricINSTANCE.Read(reader)
	return &temp
}

func (c FfiConverterOptionalMetric) Lower(value *Metric) C.RustBuffer {
	return LowerIntoRustBuffer[*Metric](c, value)
}

func (c FfiConverterOptionalMetric) LowerExternal(value *Metric) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[*Metric](c, value))
}

func (_ FfiConverterOptionalMetric) Write(writer io.Writer, value *Metric) {
	if value == nil {
		writeInt8(writer, 0)
	} else {
		writeInt8(writer, 1)
		FfiConverterMetricINSTANCE.Write(writer, *value)
	}
}

type FfiDestroyerOptionalMetric struct{}

func (_ FfiDestroyerOptionalMetric) Destroy(value *Metric) {
	if value != nil {
		FfiDestroyerMetric{}.Destroy(*value)
	}
}

type FfiConverterOptionalPutOptions struct{}

var FfiConverterOptionalPutOptionsINSTANCE = FfiConverterOptionalPutOptions{}

func (c FfiConverterOptionalPutOptions) Lift(rb RustBufferI) *PutOptions {
	return LiftFromRustBuffer[*PutOptions](c, rb)
}

func (_ FfiConverterOptionalPutOptions) Read(reader io.Reader) *PutOptions {
	if readInt8(reader) == 0 {
		return nil
	}
	temp := FfiConverterPutOptionsINSTANCE.Read(reader)
	return &temp
}

func (c FfiConverterOptionalPutOptions) Lower(value *PutOptions) C.RustBuffer {
	return LowerIntoRustBuffer[*PutOptions](c, value)
}

func (c FfiConverterOptionalPutOptions) LowerExternal(value *PutOptions) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[*PutOptions](c, value))
}

func (_ FfiConverterOptionalPutOptions) Write(writer io.Writer, value *PutOptions) {
	if value == nil {
		writeInt8(writer, 0)
	} else {
		writeInt8(writer, 1)
		FfiConverterPutOptionsINSTANCE.Write(writer, *value)
	}
}

type FfiDestroyerOptionalPutOptions struct{}

func (_ FfiDestroyerOptionalPutOptions) Destroy(value *PutOptions) {
	if value != nil {
		FfiDestroyerPutOptions{}.Destroy(*value)
	}
}

type FfiConverterOptionalTracingOptions struct{}

var FfiConverterOptionalTracingOptionsINSTANCE = FfiConverterOptionalTracingOptions{}

func (c FfiConverterOptionalTracingOptions) Lift(rb RustBufferI) *TracingOptions {
	return LiftFromRustBuffer[*TracingOptions](c, rb)
}

func (_ FfiConverterOptionalTracingOptions) Read(reader io.Reader) *TracingOptions {
	if readInt8(reader) == 0 {
		return nil
	}
	temp := FfiConverterTracingOptionsINSTANCE.Read(reader)
	return &temp
}

func (c FfiConverterOptionalTracingOptions) Lower(value *TracingOptions) C.RustBuffer {
	return LowerIntoRustBuffer[*TracingOptions](c, value)
}

func (c FfiConverterOptionalTracingOptions) LowerExternal(value *TracingOptions) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[*TracingOptions](c, value))
}

func (_ FfiConverterOptionalTracingOptions) Write(writer io.Writer, value *TracingOptions) {
	if value == nil {
		writeInt8(writer, 0)
	} else {
		writeInt8(writer, 1)
		FfiConverterTracingOptionsINSTANCE.Write(writer, *value)
	}
}

type FfiDestroyerOptionalTracingOptions struct{}

func (_ FfiDestroyerOptionalTracingOptions) Destroy(value *TracingOptions) {
	if value != nil {
		FfiDestroyerTracingOptions{}.Destroy(*value)
	}
}

type FfiConverterOptionalVersionedCompactions struct{}

var FfiConverterOptionalVersionedCompactionsINSTANCE = FfiConverterOptionalVersionedCompactions{}

func (c FfiConverterOptionalVersionedCompactions) Lift(rb RustBufferI) *VersionedCompactions {
	return LiftFromRustBuffer[*VersionedCompactions](c, rb)
}

func (_ FfiConverterOptionalVersionedCompactions) Read(reader io.Reader) *VersionedCompactions {
	if readInt8(reader) == 0 {
		return nil
	}
	temp := FfiConverterVersionedCompactionsINSTANCE.Read(reader)
	return &temp
}

func (c FfiConverterOptionalVersionedCompactions) Lower(value *VersionedCompactions) C.RustBuffer {
	return LowerIntoRustBuffer[*VersionedCompactions](c, value)
}

func (c FfiConverterOptionalVersionedCompactions) LowerExternal(value *VersionedCompactions) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[*VersionedCompactions](c, value))
}

func (_ FfiConverterOptionalVersionedCompactions) Write(writer io.Writer, value *VersionedCompactions) {
	if value == nil {
		writeInt8(writer, 0)
	} else {
		writeInt8(writer, 1)
		FfiConverterVersionedCompactionsINSTANCE.Write(writer, *value)
	}
}

type FfiDestroyerOptionalVersionedCompactions struct{}

func (_ FfiDestroyerOptionalVersionedCompactions) Destroy(value *VersionedCompactions) {
	if value != nil {
		FfiDestroyerVersionedCompactions{}.Destroy(*value)
	}
}

type FfiConverterOptionalVersionedManifest struct{}

var FfiConverterOptionalVersionedManifestINSTANCE = FfiConverterOptionalVersionedManifest{}

func (c FfiConverterOptionalVersionedManifest) Lift(rb RustBufferI) *VersionedManifest {
	return LiftFromRustBuffer[*VersionedManifest](c, rb)
}

func (_ FfiConverterOptionalVersionedManifest) Read(reader io.Reader) *VersionedManifest {
	if readInt8(reader) == 0 {
		return nil
	}
	temp := FfiConverterVersionedManifestINSTANCE.Read(reader)
	return &temp
}

func (c FfiConverterOptionalVersionedManifest) Lower(value *VersionedManifest) C.RustBuffer {
	return LowerIntoRustBuffer[*VersionedManifest](c, value)
}

func (c FfiConverterOptionalVersionedManifest) LowerExternal(value *VersionedManifest) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[*VersionedManifest](c, value))
}

func (_ FfiConverterOptionalVersionedManifest) Write(writer io.Writer, value *VersionedManifest) {
	if value == nil {
		writeInt8(writer, 0)
	} else {
		writeInt8(writer, 1)
		FfiConverterVersionedManifestINSTANCE.Write(writer, *value)
	}
}

type FfiDestroyerOptionalVersionedManifest struct{}

func (_ FfiDestroyerOptionalVersionedManifest) Destroy(value *VersionedManifest) {
	if value != nil {
		FfiDestroyerVersionedManifest{}.Destroy(*value)
	}
}

type FfiConverterOptionalWalRows struct{}

var FfiConverterOptionalWalRowsINSTANCE = FfiConverterOptionalWalRows{}

func (c FfiConverterOptionalWalRows) Lift(rb RustBufferI) *WalRows {
	return LiftFromRustBuffer[*WalRows](c, rb)
}

func (_ FfiConverterOptionalWalRows) Read(reader io.Reader) *WalRows {
	if readInt8(reader) == 0 {
		return nil
	}
	temp := FfiConverterWalRowsINSTANCE.Read(reader)
	return &temp
}

func (c FfiConverterOptionalWalRows) Lower(value *WalRows) C.RustBuffer {
	return LowerIntoRustBuffer[*WalRows](c, value)
}

func (c FfiConverterOptionalWalRows) LowerExternal(value *WalRows) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[*WalRows](c, value))
}

func (_ FfiConverterOptionalWalRows) Write(writer io.Writer, value *WalRows) {
	if value == nil {
		writeInt8(writer, 0)
	} else {
		writeInt8(writer, 1)
		FfiConverterWalRowsINSTANCE.Write(writer, *value)
	}
}

type FfiDestroyerOptionalWalRows struct{}

func (_ FfiDestroyerOptionalWalRows) Destroy(value *WalRows) {
	if value != nil {
		FfiDestroyerWalRows{}.Destroy(*value)
	}
}

type FfiConverterOptionalCloseReason struct{}

var FfiConverterOptionalCloseReasonINSTANCE = FfiConverterOptionalCloseReason{}

func (c FfiConverterOptionalCloseReason) Lift(rb RustBufferI) *CloseReason {
	return LiftFromRustBuffer[*CloseReason](c, rb)
}

func (_ FfiConverterOptionalCloseReason) Read(reader io.Reader) *CloseReason {
	if readInt8(reader) == 0 {
		return nil
	}
	temp := FfiConverterCloseReasonINSTANCE.Read(reader)
	return &temp
}

func (c FfiConverterOptionalCloseReason) Lower(value *CloseReason) C.RustBuffer {
	return LowerIntoRustBuffer[*CloseReason](c, value)
}

func (c FfiConverterOptionalCloseReason) LowerExternal(value *CloseReason) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[*CloseReason](c, value))
}

func (_ FfiConverterOptionalCloseReason) Write(writer io.Writer, value *CloseReason) {
	if value == nil {
		writeInt8(writer, 0)
	} else {
		writeInt8(writer, 1)
		FfiConverterCloseReasonINSTANCE.Write(writer, *value)
	}
}

type FfiDestroyerOptionalCloseReason struct{}

func (_ FfiDestroyerOptionalCloseReason) Destroy(value *CloseReason) {
	if value != nil {
		FfiDestroyerCloseReason{}.Destroy(*value)
	}
}

type FfiConverterOptionalCompressionCodec struct{}

var FfiConverterOptionalCompressionCodecINSTANCE = FfiConverterOptionalCompressionCodec{}

func (c FfiConverterOptionalCompressionCodec) Lift(rb RustBufferI) *CompressionCodec {
	return LiftFromRustBuffer[*CompressionCodec](c, rb)
}

func (_ FfiConverterOptionalCompressionCodec) Read(reader io.Reader) *CompressionCodec {
	if readInt8(reader) == 0 {
		return nil
	}
	temp := FfiConverterCompressionCodecINSTANCE.Read(reader)
	return &temp
}

func (c FfiConverterOptionalCompressionCodec) Lower(value *CompressionCodec) C.RustBuffer {
	return LowerIntoRustBuffer[*CompressionCodec](c, value)
}

func (c FfiConverterOptionalCompressionCodec) LowerExternal(value *CompressionCodec) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[*CompressionCodec](c, value))
}

func (_ FfiConverterOptionalCompressionCodec) Write(writer io.Writer, value *CompressionCodec) {
	if value == nil {
		writeInt8(writer, 0)
	} else {
		writeInt8(writer, 1)
		FfiConverterCompressionCodecINSTANCE.Write(writer, *value)
	}
}

type FfiDestroyerOptionalCompressionCodec struct{}

func (_ FfiDestroyerOptionalCompressionCodec) Destroy(value *CompressionCodec) {
	if value != nil {
		FfiDestroyerCompressionCodec{}.Destroy(*value)
	}
}

type FfiConverterOptionalFilterContext struct{}

var FfiConverterOptionalFilterContextINSTANCE = FfiConverterOptionalFilterContext{}

func (c FfiConverterOptionalFilterContext) Lift(rb RustBufferI) *FilterContext {
	return LiftFromRustBuffer[*FilterContext](c, rb)
}

func (_ FfiConverterOptionalFilterContext) Read(reader io.Reader) *FilterContext {
	if readInt8(reader) == 0 {
		return nil
	}
	temp := FfiConverterFilterContextINSTANCE.Read(reader)
	return &temp
}

func (c FfiConverterOptionalFilterContext) Lower(value *FilterContext) C.RustBuffer {
	return LowerIntoRustBuffer[*FilterContext](c, value)
}

func (c FfiConverterOptionalFilterContext) LowerExternal(value *FilterContext) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[*FilterContext](c, value))
}

func (_ FfiConverterOptionalFilterContext) Write(writer io.Writer, value *FilterContext) {
	if value == nil {
		writeInt8(writer, 0)
	} else {
		writeInt8(writer, 1)
		FfiConverterFilterContextINSTANCE.Write(writer, *value)
	}
}

type FfiDestroyerOptionalFilterContext struct{}

func (_ FfiDestroyerOptionalFilterContext) Destroy(value *FilterContext) {
	if value != nil {
		FfiDestroyerFilterContext{}.Destroy(*value)
	}
}

type FfiConverterOptionalFlushType struct{}

var FfiConverterOptionalFlushTypeINSTANCE = FfiConverterOptionalFlushType{}

func (c FfiConverterOptionalFlushType) Lift(rb RustBufferI) *FlushType {
	return LiftFromRustBuffer[*FlushType](c, rb)
}

func (_ FfiConverterOptionalFlushType) Read(reader io.Reader) *FlushType {
	if readInt8(reader) == 0 {
		return nil
	}
	temp := FfiConverterFlushTypeINSTANCE.Read(reader)
	return &temp
}

func (c FfiConverterOptionalFlushType) Lower(value *FlushType) C.RustBuffer {
	return LowerIntoRustBuffer[*FlushType](c, value)
}

func (c FfiConverterOptionalFlushType) LowerExternal(value *FlushType) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[*FlushType](c, value))
}

func (_ FfiConverterOptionalFlushType) Write(writer io.Writer, value *FlushType) {
	if value == nil {
		writeInt8(writer, 0)
	} else {
		writeInt8(writer, 1)
		FfiConverterFlushTypeINSTANCE.Write(writer, *value)
	}
}

type FfiDestroyerOptionalFlushType struct{}

func (_ FfiDestroyerOptionalFlushType) Destroy(value *FlushType) {
	if value != nil {
		FfiDestroyerFlushType{}.Destroy(*value)
	}
}

type FfiConverterOptionalIterationOrder struct{}

var FfiConverterOptionalIterationOrderINSTANCE = FfiConverterOptionalIterationOrder{}

func (c FfiConverterOptionalIterationOrder) Lift(rb RustBufferI) *IterationOrder {
	return LiftFromRustBuffer[*IterationOrder](c, rb)
}

func (_ FfiConverterOptionalIterationOrder) Read(reader io.Reader) *IterationOrder {
	if readInt8(reader) == 0 {
		return nil
	}
	temp := FfiConverterIterationOrderINSTANCE.Read(reader)
	return &temp
}

func (c FfiConverterOptionalIterationOrder) Lower(value *IterationOrder) C.RustBuffer {
	return LowerIntoRustBuffer[*IterationOrder](c, value)
}

func (c FfiConverterOptionalIterationOrder) LowerExternal(value *IterationOrder) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[*IterationOrder](c, value))
}

func (_ FfiConverterOptionalIterationOrder) Write(writer io.Writer, value *IterationOrder) {
	if value == nil {
		writeInt8(writer, 0)
	} else {
		writeInt8(writer, 1)
		FfiConverterIterationOrderINSTANCE.Write(writer, *value)
	}
}

type FfiDestroyerOptionalIterationOrder struct{}

func (_ FfiDestroyerOptionalIterationOrder) Destroy(value *IterationOrder) {
	if value != nil {
		FfiDestroyerIterationOrder{}.Destroy(*value)
	}
}

type FfiConverterSequenceUint64 struct{}

var FfiConverterSequenceUint64INSTANCE = FfiConverterSequenceUint64{}

func (c FfiConverterSequenceUint64) Lift(rb RustBufferI) []uint64 {
	return LiftFromRustBuffer[[]uint64](c, rb)
}

func (c FfiConverterSequenceUint64) Read(reader io.Reader) []uint64 {
	length := readInt32(reader)
	if length == 0 {
		return nil
	}
	result := make([]uint64, 0, length)
	for i := int32(0); i < length; i++ {
		result = append(result, FfiConverterUint64INSTANCE.Read(reader))
	}
	return result
}

func (c FfiConverterSequenceUint64) Lower(value []uint64) C.RustBuffer {
	return LowerIntoRustBuffer[[]uint64](c, value)
}

func (c FfiConverterSequenceUint64) LowerExternal(value []uint64) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[[]uint64](c, value))
}

func (c FfiConverterSequenceUint64) Write(writer io.Writer, value []uint64) {
	if len(value) > math.MaxInt32 {
		panic("[]uint64 is too large to fit into Int32")
	}

	writeInt32(writer, int32(len(value)))
	for _, item := range value {
		FfiConverterUint64INSTANCE.Write(writer, item)
	}
}

type FfiDestroyerSequenceUint64 struct{}

func (FfiDestroyerSequenceUint64) Destroy(sequence []uint64) {
	for _, value := range sequence {
		FfiDestroyerUint64{}.Destroy(value)
	}
}

type FfiConverterSequenceFloat64 struct{}

var FfiConverterSequenceFloat64INSTANCE = FfiConverterSequenceFloat64{}

func (c FfiConverterSequenceFloat64) Lift(rb RustBufferI) []float64 {
	return LiftFromRustBuffer[[]float64](c, rb)
}

func (c FfiConverterSequenceFloat64) Read(reader io.Reader) []float64 {
	length := readInt32(reader)
	if length == 0 {
		return nil
	}
	result := make([]float64, 0, length)
	for i := int32(0); i < length; i++ {
		result = append(result, FfiConverterFloat64INSTANCE.Read(reader))
	}
	return result
}

func (c FfiConverterSequenceFloat64) Lower(value []float64) C.RustBuffer {
	return LowerIntoRustBuffer[[]float64](c, value)
}

func (c FfiConverterSequenceFloat64) LowerExternal(value []float64) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[[]float64](c, value))
}

func (c FfiConverterSequenceFloat64) Write(writer io.Writer, value []float64) {
	if len(value) > math.MaxInt32 {
		panic("[]float64 is too large to fit into Int32")
	}

	writeInt32(writer, int32(len(value)))
	for _, item := range value {
		FfiConverterFloat64INSTANCE.Write(writer, item)
	}
}

type FfiDestroyerSequenceFloat64 struct{}

func (FfiDestroyerSequenceFloat64) Destroy(sequence []float64) {
	for _, value := range sequence {
		FfiDestroyerFloat64{}.Destroy(value)
	}
}

type FfiConverterSequenceString struct{}

var FfiConverterSequenceStringINSTANCE = FfiConverterSequenceString{}

func (c FfiConverterSequenceString) Lift(rb RustBufferI) []string {
	return LiftFromRustBuffer[[]string](c, rb)
}

func (c FfiConverterSequenceString) Read(reader io.Reader) []string {
	length := readInt32(reader)
	if length == 0 {
		return nil
	}
	result := make([]string, 0, length)
	for i := int32(0); i < length; i++ {
		result = append(result, FfiConverterStringINSTANCE.Read(reader))
	}
	return result
}

func (c FfiConverterSequenceString) Lower(value []string) C.RustBuffer {
	return LowerIntoRustBuffer[[]string](c, value)
}

func (c FfiConverterSequenceString) LowerExternal(value []string) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[[]string](c, value))
}

func (c FfiConverterSequenceString) Write(writer io.Writer, value []string) {
	if len(value) > math.MaxInt32 {
		panic("[]string is too large to fit into Int32")
	}

	writeInt32(writer, int32(len(value)))
	for _, item := range value {
		FfiConverterStringINSTANCE.Write(writer, item)
	}
}

type FfiDestroyerSequenceString struct{}

func (FfiDestroyerSequenceString) Destroy(sequence []string) {
	for _, value := range sequence {
		FfiDestroyerString{}.Destroy(value)
	}
}

type FfiConverterSequenceBytes struct{}

var FfiConverterSequenceBytesINSTANCE = FfiConverterSequenceBytes{}

func (c FfiConverterSequenceBytes) Lift(rb RustBufferI) [][]byte {
	return LiftFromRustBuffer[[][]byte](c, rb)
}

func (c FfiConverterSequenceBytes) Read(reader io.Reader) [][]byte {
	length := readInt32(reader)
	if length == 0 {
		return nil
	}
	result := make([][]byte, 0, length)
	for i := int32(0); i < length; i++ {
		result = append(result, FfiConverterBytesINSTANCE.Read(reader))
	}
	return result
}

func (c FfiConverterSequenceBytes) Lower(value [][]byte) C.RustBuffer {
	return LowerIntoRustBuffer[[][]byte](c, value)
}

func (c FfiConverterSequenceBytes) LowerExternal(value [][]byte) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[[][]byte](c, value))
}

func (c FfiConverterSequenceBytes) Write(writer io.Writer, value [][]byte) {
	if len(value) > math.MaxInt32 {
		panic("[][]byte is too large to fit into Int32")
	}

	writeInt32(writer, int32(len(value)))
	for _, item := range value {
		FfiConverterBytesINSTANCE.Write(writer, item)
	}
}

type FfiDestroyerSequenceBytes struct{}

func (FfiDestroyerSequenceBytes) Destroy(sequence [][]byte) {
	for _, value := range sequence {
		FfiDestroyerBytes{}.Destroy(value)
	}
}

type FfiConverterSequenceFilterPolicy struct{}

var FfiConverterSequenceFilterPolicyINSTANCE = FfiConverterSequenceFilterPolicy{}

func (c FfiConverterSequenceFilterPolicy) Lift(rb RustBufferI) []*FilterPolicy {
	return LiftFromRustBuffer[[]*FilterPolicy](c, rb)
}

func (c FfiConverterSequenceFilterPolicy) Read(reader io.Reader) []*FilterPolicy {
	length := readInt32(reader)
	if length == 0 {
		return nil
	}
	result := make([]*FilterPolicy, 0, length)
	for i := int32(0); i < length; i++ {
		result = append(result, FfiConverterFilterPolicyINSTANCE.Read(reader))
	}
	return result
}

func (c FfiConverterSequenceFilterPolicy) Lower(value []*FilterPolicy) C.RustBuffer {
	return LowerIntoRustBuffer[[]*FilterPolicy](c, value)
}

func (c FfiConverterSequenceFilterPolicy) LowerExternal(value []*FilterPolicy) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[[]*FilterPolicy](c, value))
}

func (c FfiConverterSequenceFilterPolicy) Write(writer io.Writer, value []*FilterPolicy) {
	if len(value) > math.MaxInt32 {
		panic("[]*FilterPolicy is too large to fit into Int32")
	}

	writeInt32(writer, int32(len(value)))
	for _, item := range value {
		FfiConverterFilterPolicyINSTANCE.Write(writer, item)
	}
}

type FfiDestroyerSequenceFilterPolicy struct{}

func (FfiDestroyerSequenceFilterPolicy) Destroy(sequence []*FilterPolicy) {
	for _, value := range sequence {
		FfiDestroyerFilterPolicy{}.Destroy(value)
	}
}

type FfiConverterSequenceCheckpoint struct{}

var FfiConverterSequenceCheckpointINSTANCE = FfiConverterSequenceCheckpoint{}

func (c FfiConverterSequenceCheckpoint) Lift(rb RustBufferI) []Checkpoint {
	return LiftFromRustBuffer[[]Checkpoint](c, rb)
}

func (c FfiConverterSequenceCheckpoint) Read(reader io.Reader) []Checkpoint {
	length := readInt32(reader)
	if length == 0 {
		return nil
	}
	result := make([]Checkpoint, 0, length)
	for i := int32(0); i < length; i++ {
		result = append(result, FfiConverterCheckpointINSTANCE.Read(reader))
	}
	return result
}

func (c FfiConverterSequenceCheckpoint) Lower(value []Checkpoint) C.RustBuffer {
	return LowerIntoRustBuffer[[]Checkpoint](c, value)
}

func (c FfiConverterSequenceCheckpoint) LowerExternal(value []Checkpoint) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[[]Checkpoint](c, value))
}

func (c FfiConverterSequenceCheckpoint) Write(writer io.Writer, value []Checkpoint) {
	if len(value) > math.MaxInt32 {
		panic("[]Checkpoint is too large to fit into Int32")
	}

	writeInt32(writer, int32(len(value)))
	for _, item := range value {
		FfiConverterCheckpointINSTANCE.Write(writer, item)
	}
}

type FfiDestroyerSequenceCheckpoint struct{}

func (FfiDestroyerSequenceCheckpoint) Destroy(sequence []Checkpoint) {
	for _, value := range sequence {
		FfiDestroyerCheckpoint{}.Destroy(value)
	}
}

type FfiConverterSequenceCompaction struct{}

var FfiConverterSequenceCompactionINSTANCE = FfiConverterSequenceCompaction{}

func (c FfiConverterSequenceCompaction) Lift(rb RustBufferI) []Compaction {
	return LiftFromRustBuffer[[]Compaction](c, rb)
}

func (c FfiConverterSequenceCompaction) Read(reader io.Reader) []Compaction {
	length := readInt32(reader)
	if length == 0 {
		return nil
	}
	result := make([]Compaction, 0, length)
	for i := int32(0); i < length; i++ {
		result = append(result, FfiConverterCompactionINSTANCE.Read(reader))
	}
	return result
}

func (c FfiConverterSequenceCompaction) Lower(value []Compaction) C.RustBuffer {
	return LowerIntoRustBuffer[[]Compaction](c, value)
}

func (c FfiConverterSequenceCompaction) LowerExternal(value []Compaction) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[[]Compaction](c, value))
}

func (c FfiConverterSequenceCompaction) Write(writer io.Writer, value []Compaction) {
	if len(value) > math.MaxInt32 {
		panic("[]Compaction is too large to fit into Int32")
	}

	writeInt32(writer, int32(len(value)))
	for _, item := range value {
		FfiConverterCompactionINSTANCE.Write(writer, item)
	}
}

type FfiDestroyerSequenceCompaction struct{}

func (FfiDestroyerSequenceCompaction) Destroy(sequence []Compaction) {
	for _, value := range sequence {
		FfiDestroyerCompaction{}.Destroy(value)
	}
}

type FfiConverterSequenceExternalDb struct{}

var FfiConverterSequenceExternalDbINSTANCE = FfiConverterSequenceExternalDb{}

func (c FfiConverterSequenceExternalDb) Lift(rb RustBufferI) []ExternalDb {
	return LiftFromRustBuffer[[]ExternalDb](c, rb)
}

func (c FfiConverterSequenceExternalDb) Read(reader io.Reader) []ExternalDb {
	length := readInt32(reader)
	if length == 0 {
		return nil
	}
	result := make([]ExternalDb, 0, length)
	for i := int32(0); i < length; i++ {
		result = append(result, FfiConverterExternalDbINSTANCE.Read(reader))
	}
	return result
}

func (c FfiConverterSequenceExternalDb) Lower(value []ExternalDb) C.RustBuffer {
	return LowerIntoRustBuffer[[]ExternalDb](c, value)
}

func (c FfiConverterSequenceExternalDb) LowerExternal(value []ExternalDb) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[[]ExternalDb](c, value))
}

func (c FfiConverterSequenceExternalDb) Write(writer io.Writer, value []ExternalDb) {
	if len(value) > math.MaxInt32 {
		panic("[]ExternalDb is too large to fit into Int32")
	}

	writeInt32(writer, int32(len(value)))
	for _, item := range value {
		FfiConverterExternalDbINSTANCE.Write(writer, item)
	}
}

type FfiDestroyerSequenceExternalDb struct{}

func (FfiDestroyerSequenceExternalDb) Destroy(sequence []ExternalDb) {
	for _, value := range sequence {
		FfiDestroyerExternalDb{}.Destroy(value)
	}
}

type FfiConverterSequenceKeyValue struct{}

var FfiConverterSequenceKeyValueINSTANCE = FfiConverterSequenceKeyValue{}

func (c FfiConverterSequenceKeyValue) Lift(rb RustBufferI) []KeyValue {
	return LiftFromRustBuffer[[]KeyValue](c, rb)
}

func (c FfiConverterSequenceKeyValue) Read(reader io.Reader) []KeyValue {
	length := readInt32(reader)
	if length == 0 {
		return nil
	}
	result := make([]KeyValue, 0, length)
	for i := int32(0); i < length; i++ {
		result = append(result, FfiConverterKeyValueINSTANCE.Read(reader))
	}
	return result
}

func (c FfiConverterSequenceKeyValue) Lower(value []KeyValue) C.RustBuffer {
	return LowerIntoRustBuffer[[]KeyValue](c, value)
}

func (c FfiConverterSequenceKeyValue) LowerExternal(value []KeyValue) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[[]KeyValue](c, value))
}

func (c FfiConverterSequenceKeyValue) Write(writer io.Writer, value []KeyValue) {
	if len(value) > math.MaxInt32 {
		panic("[]KeyValue is too large to fit into Int32")
	}

	writeInt32(writer, int32(len(value)))
	for _, item := range value {
		FfiConverterKeyValueINSTANCE.Write(writer, item)
	}
}

type FfiDestroyerSequenceKeyValue struct{}

func (FfiDestroyerSequenceKeyValue) Destroy(sequence []KeyValue) {
	for _, value := range sequence {
		FfiDestroyerKeyValue{}.Destroy(value)
	}
}

type FfiConverterSequenceMetric struct{}

var FfiConverterSequenceMetricINSTANCE = FfiConverterSequenceMetric{}

func (c FfiConverterSequenceMetric) Lift(rb RustBufferI) []Metric {
	return LiftFromRustBuffer[[]Metric](c, rb)
}

func (c FfiConverterSequenceMetric) Read(reader io.Reader) []Metric {
	length := readInt32(reader)
	if length == 0 {
		return nil
	}
	result := make([]Metric, 0, length)
	for i := int32(0); i < length; i++ {
		result = append(result, FfiConverterMetricINSTANCE.Read(reader))
	}
	return result
}

func (c FfiConverterSequenceMetric) Lower(value []Metric) C.RustBuffer {
	return LowerIntoRustBuffer[[]Metric](c, value)
}

func (c FfiConverterSequenceMetric) LowerExternal(value []Metric) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[[]Metric](c, value))
}

func (c FfiConverterSequenceMetric) Write(writer io.Writer, value []Metric) {
	if len(value) > math.MaxInt32 {
		panic("[]Metric is too large to fit into Int32")
	}

	writeInt32(writer, int32(len(value)))
	for _, item := range value {
		FfiConverterMetricINSTANCE.Write(writer, item)
	}
}

type FfiDestroyerSequenceMetric struct{}

func (FfiDestroyerSequenceMetric) Destroy(sequence []Metric) {
	for _, value := range sequence {
		FfiDestroyerMetric{}.Destroy(value)
	}
}

type FfiConverterSequenceMetricLabel struct{}

var FfiConverterSequenceMetricLabelINSTANCE = FfiConverterSequenceMetricLabel{}

func (c FfiConverterSequenceMetricLabel) Lift(rb RustBufferI) []MetricLabel {
	return LiftFromRustBuffer[[]MetricLabel](c, rb)
}

func (c FfiConverterSequenceMetricLabel) Read(reader io.Reader) []MetricLabel {
	length := readInt32(reader)
	if length == 0 {
		return nil
	}
	result := make([]MetricLabel, 0, length)
	for i := int32(0); i < length; i++ {
		result = append(result, FfiConverterMetricLabelINSTANCE.Read(reader))
	}
	return result
}

func (c FfiConverterSequenceMetricLabel) Lower(value []MetricLabel) C.RustBuffer {
	return LowerIntoRustBuffer[[]MetricLabel](c, value)
}

func (c FfiConverterSequenceMetricLabel) LowerExternal(value []MetricLabel) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[[]MetricLabel](c, value))
}

func (c FfiConverterSequenceMetricLabel) Write(writer io.Writer, value []MetricLabel) {
	if len(value) > math.MaxInt32 {
		panic("[]MetricLabel is too large to fit into Int32")
	}

	writeInt32(writer, int32(len(value)))
	for _, item := range value {
		FfiConverterMetricLabelINSTANCE.Write(writer, item)
	}
}

type FfiDestroyerSequenceMetricLabel struct{}

func (FfiDestroyerSequenceMetricLabel) Destroy(sequence []MetricLabel) {
	for _, value := range sequence {
		FfiDestroyerMetricLabel{}.Destroy(value)
	}
}

type FfiConverterSequenceRowEntry struct{}

var FfiConverterSequenceRowEntryINSTANCE = FfiConverterSequenceRowEntry{}

func (c FfiConverterSequenceRowEntry) Lift(rb RustBufferI) []RowEntry {
	return LiftFromRustBuffer[[]RowEntry](c, rb)
}

func (c FfiConverterSequenceRowEntry) Read(reader io.Reader) []RowEntry {
	length := readInt32(reader)
	if length == 0 {
		return nil
	}
	result := make([]RowEntry, 0, length)
	for i := int32(0); i < length; i++ {
		result = append(result, FfiConverterRowEntryINSTANCE.Read(reader))
	}
	return result
}

func (c FfiConverterSequenceRowEntry) Lower(value []RowEntry) C.RustBuffer {
	return LowerIntoRustBuffer[[]RowEntry](c, value)
}

func (c FfiConverterSequenceRowEntry) LowerExternal(value []RowEntry) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[[]RowEntry](c, value))
}

func (c FfiConverterSequenceRowEntry) Write(writer io.Writer, value []RowEntry) {
	if len(value) > math.MaxInt32 {
		panic("[]RowEntry is too large to fit into Int32")
	}

	writeInt32(writer, int32(len(value)))
	for _, item := range value {
		FfiConverterRowEntryINSTANCE.Write(writer, item)
	}
}

type FfiDestroyerSequenceRowEntry struct{}

func (FfiDestroyerSequenceRowEntry) Destroy(sequence []RowEntry) {
	for _, value := range sequence {
		FfiDestroyerRowEntry{}.Destroy(value)
	}
}

type FfiConverterSequenceSegment struct{}

var FfiConverterSequenceSegmentINSTANCE = FfiConverterSequenceSegment{}

func (c FfiConverterSequenceSegment) Lift(rb RustBufferI) []Segment {
	return LiftFromRustBuffer[[]Segment](c, rb)
}

func (c FfiConverterSequenceSegment) Read(reader io.Reader) []Segment {
	length := readInt32(reader)
	if length == 0 {
		return nil
	}
	result := make([]Segment, 0, length)
	for i := int32(0); i < length; i++ {
		result = append(result, FfiConverterSegmentINSTANCE.Read(reader))
	}
	return result
}

func (c FfiConverterSequenceSegment) Lower(value []Segment) C.RustBuffer {
	return LowerIntoRustBuffer[[]Segment](c, value)
}

func (c FfiConverterSequenceSegment) LowerExternal(value []Segment) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[[]Segment](c, value))
}

func (c FfiConverterSequenceSegment) Write(writer io.Writer, value []Segment) {
	if len(value) > math.MaxInt32 {
		panic("[]Segment is too large to fit into Int32")
	}

	writeInt32(writer, int32(len(value)))
	for _, item := range value {
		FfiConverterSegmentINSTANCE.Write(writer, item)
	}
}

type FfiDestroyerSequenceSegment struct{}

func (FfiDestroyerSequenceSegment) Destroy(sequence []Segment) {
	for _, value := range sequence {
		FfiDestroyerSegment{}.Destroy(value)
	}
}

type FfiConverterSequenceSegmentPrefix struct{}

var FfiConverterSequenceSegmentPrefixINSTANCE = FfiConverterSequenceSegmentPrefix{}

func (c FfiConverterSequenceSegmentPrefix) Lift(rb RustBufferI) []SegmentPrefix {
	return LiftFromRustBuffer[[]SegmentPrefix](c, rb)
}

func (c FfiConverterSequenceSegmentPrefix) Read(reader io.Reader) []SegmentPrefix {
	length := readInt32(reader)
	if length == 0 {
		return nil
	}
	result := make([]SegmentPrefix, 0, length)
	for i := int32(0); i < length; i++ {
		result = append(result, FfiConverterSegmentPrefixINSTANCE.Read(reader))
	}
	return result
}

func (c FfiConverterSequenceSegmentPrefix) Lower(value []SegmentPrefix) C.RustBuffer {
	return LowerIntoRustBuffer[[]SegmentPrefix](c, value)
}

func (c FfiConverterSequenceSegmentPrefix) LowerExternal(value []SegmentPrefix) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[[]SegmentPrefix](c, value))
}

func (c FfiConverterSequenceSegmentPrefix) Write(writer io.Writer, value []SegmentPrefix) {
	if len(value) > math.MaxInt32 {
		panic("[]SegmentPrefix is too large to fit into Int32")
	}

	writeInt32(writer, int32(len(value)))
	for _, item := range value {
		FfiConverterSegmentPrefixINSTANCE.Write(writer, item)
	}
}

type FfiDestroyerSequenceSegmentPrefix struct{}

func (FfiDestroyerSequenceSegmentPrefix) Destroy(sequence []SegmentPrefix) {
	for _, value := range sequence {
		FfiDestroyerSegmentPrefix{}.Destroy(value)
	}
}

type FfiConverterSequenceSortedRun struct{}

var FfiConverterSequenceSortedRunINSTANCE = FfiConverterSequenceSortedRun{}

func (c FfiConverterSequenceSortedRun) Lift(rb RustBufferI) []SortedRun {
	return LiftFromRustBuffer[[]SortedRun](c, rb)
}

func (c FfiConverterSequenceSortedRun) Read(reader io.Reader) []SortedRun {
	length := readInt32(reader)
	if length == 0 {
		return nil
	}
	result := make([]SortedRun, 0, length)
	for i := int32(0); i < length; i++ {
		result = append(result, FfiConverterSortedRunINSTANCE.Read(reader))
	}
	return result
}

func (c FfiConverterSequenceSortedRun) Lower(value []SortedRun) C.RustBuffer {
	return LowerIntoRustBuffer[[]SortedRun](c, value)
}

func (c FfiConverterSequenceSortedRun) LowerExternal(value []SortedRun) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[[]SortedRun](c, value))
}

func (c FfiConverterSequenceSortedRun) Write(writer io.Writer, value []SortedRun) {
	if len(value) > math.MaxInt32 {
		panic("[]SortedRun is too large to fit into Int32")
	}

	writeInt32(writer, int32(len(value)))
	for _, item := range value {
		FfiConverterSortedRunINSTANCE.Write(writer, item)
	}
}

type FfiDestroyerSequenceSortedRun struct{}

func (FfiDestroyerSequenceSortedRun) Destroy(sequence []SortedRun) {
	for _, value := range sequence {
		FfiDestroyerSortedRun{}.Destroy(value)
	}
}

type FfiConverterSequenceSsTableHandle struct{}

var FfiConverterSequenceSsTableHandleINSTANCE = FfiConverterSequenceSsTableHandle{}

func (c FfiConverterSequenceSsTableHandle) Lift(rb RustBufferI) []SsTableHandle {
	return LiftFromRustBuffer[[]SsTableHandle](c, rb)
}

func (c FfiConverterSequenceSsTableHandle) Read(reader io.Reader) []SsTableHandle {
	length := readInt32(reader)
	if length == 0 {
		return nil
	}
	result := make([]SsTableHandle, 0, length)
	for i := int32(0); i < length; i++ {
		result = append(result, FfiConverterSsTableHandleINSTANCE.Read(reader))
	}
	return result
}

func (c FfiConverterSequenceSsTableHandle) Lower(value []SsTableHandle) C.RustBuffer {
	return LowerIntoRustBuffer[[]SsTableHandle](c, value)
}

func (c FfiConverterSequenceSsTableHandle) LowerExternal(value []SsTableHandle) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[[]SsTableHandle](c, value))
}

func (c FfiConverterSequenceSsTableHandle) Write(writer io.Writer, value []SsTableHandle) {
	if len(value) > math.MaxInt32 {
		panic("[]SsTableHandle is too large to fit into Int32")
	}

	writeInt32(writer, int32(len(value)))
	for _, item := range value {
		FfiConverterSsTableHandleINSTANCE.Write(writer, item)
	}
}

type FfiDestroyerSequenceSsTableHandle struct{}

func (FfiDestroyerSequenceSsTableHandle) Destroy(sequence []SsTableHandle) {
	for _, value := range sequence {
		FfiDestroyerSsTableHandle{}.Destroy(value)
	}
}

type FfiConverterSequenceSsTableId struct{}

var FfiConverterSequenceSsTableIdINSTANCE = FfiConverterSequenceSsTableId{}

func (c FfiConverterSequenceSsTableId) Lift(rb RustBufferI) []SsTableId {
	return LiftFromRustBuffer[[]SsTableId](c, rb)
}

func (c FfiConverterSequenceSsTableId) Read(reader io.Reader) []SsTableId {
	length := readInt32(reader)
	if length == 0 {
		return nil
	}
	result := make([]SsTableId, 0, length)
	for i := int32(0); i < length; i++ {
		result = append(result, FfiConverterSsTableIdINSTANCE.Read(reader))
	}
	return result
}

func (c FfiConverterSequenceSsTableId) Lower(value []SsTableId) C.RustBuffer {
	return LowerIntoRustBuffer[[]SsTableId](c, value)
}

func (c FfiConverterSequenceSsTableId) LowerExternal(value []SsTableId) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[[]SsTableId](c, value))
}

func (c FfiConverterSequenceSsTableId) Write(writer io.Writer, value []SsTableId) {
	if len(value) > math.MaxInt32 {
		panic("[]SsTableId is too large to fit into Int32")
	}

	writeInt32(writer, int32(len(value)))
	for _, item := range value {
		FfiConverterSsTableIdINSTANCE.Write(writer, item)
	}
}

type FfiDestroyerSequenceSsTableId struct{}

func (FfiDestroyerSequenceSsTableId) Destroy(sequence []SsTableId) {
	for _, value := range sequence {
		FfiDestroyerSsTableId{}.Destroy(value)
	}
}

type FfiConverterSequenceSsTableView struct{}

var FfiConverterSequenceSsTableViewINSTANCE = FfiConverterSequenceSsTableView{}

func (c FfiConverterSequenceSsTableView) Lift(rb RustBufferI) []SsTableView {
	return LiftFromRustBuffer[[]SsTableView](c, rb)
}

func (c FfiConverterSequenceSsTableView) Read(reader io.Reader) []SsTableView {
	length := readInt32(reader)
	if length == 0 {
		return nil
	}
	result := make([]SsTableView, 0, length)
	for i := int32(0); i < length; i++ {
		result = append(result, FfiConverterSsTableViewINSTANCE.Read(reader))
	}
	return result
}

func (c FfiConverterSequenceSsTableView) Lower(value []SsTableView) C.RustBuffer {
	return LowerIntoRustBuffer[[]SsTableView](c, value)
}

func (c FfiConverterSequenceSsTableView) LowerExternal(value []SsTableView) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[[]SsTableView](c, value))
}

func (c FfiConverterSequenceSsTableView) Write(writer io.Writer, value []SsTableView) {
	if len(value) > math.MaxInt32 {
		panic("[]SsTableView is too large to fit into Int32")
	}

	writeInt32(writer, int32(len(value)))
	for _, item := range value {
		FfiConverterSsTableViewINSTANCE.Write(writer, item)
	}
}

type FfiDestroyerSequenceSsTableView struct{}

func (FfiDestroyerSequenceSsTableView) Destroy(sequence []SsTableView) {
	for _, value := range sequence {
		FfiDestroyerSsTableView{}.Destroy(value)
	}
}

type FfiConverterSequenceVersionedCompactions struct{}

var FfiConverterSequenceVersionedCompactionsINSTANCE = FfiConverterSequenceVersionedCompactions{}

func (c FfiConverterSequenceVersionedCompactions) Lift(rb RustBufferI) []VersionedCompactions {
	return LiftFromRustBuffer[[]VersionedCompactions](c, rb)
}

func (c FfiConverterSequenceVersionedCompactions) Read(reader io.Reader) []VersionedCompactions {
	length := readInt32(reader)
	if length == 0 {
		return nil
	}
	result := make([]VersionedCompactions, 0, length)
	for i := int32(0); i < length; i++ {
		result = append(result, FfiConverterVersionedCompactionsINSTANCE.Read(reader))
	}
	return result
}

func (c FfiConverterSequenceVersionedCompactions) Lower(value []VersionedCompactions) C.RustBuffer {
	return LowerIntoRustBuffer[[]VersionedCompactions](c, value)
}

func (c FfiConverterSequenceVersionedCompactions) LowerExternal(value []VersionedCompactions) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[[]VersionedCompactions](c, value))
}

func (c FfiConverterSequenceVersionedCompactions) Write(writer io.Writer, value []VersionedCompactions) {
	if len(value) > math.MaxInt32 {
		panic("[]VersionedCompactions is too large to fit into Int32")
	}

	writeInt32(writer, int32(len(value)))
	for _, item := range value {
		FfiConverterVersionedCompactionsINSTANCE.Write(writer, item)
	}
}

type FfiDestroyerSequenceVersionedCompactions struct{}

func (FfiDestroyerSequenceVersionedCompactions) Destroy(sequence []VersionedCompactions) {
	for _, value := range sequence {
		FfiDestroyerVersionedCompactions{}.Destroy(value)
	}
}

type FfiConverterSequenceVersionedManifest struct{}

var FfiConverterSequenceVersionedManifestINSTANCE = FfiConverterSequenceVersionedManifest{}

func (c FfiConverterSequenceVersionedManifest) Lift(rb RustBufferI) []VersionedManifest {
	return LiftFromRustBuffer[[]VersionedManifest](c, rb)
}

func (c FfiConverterSequenceVersionedManifest) Read(reader io.Reader) []VersionedManifest {
	length := readInt32(reader)
	if length == 0 {
		return nil
	}
	result := make([]VersionedManifest, 0, length)
	for i := int32(0); i < length; i++ {
		result = append(result, FfiConverterVersionedManifestINSTANCE.Read(reader))
	}
	return result
}

func (c FfiConverterSequenceVersionedManifest) Lower(value []VersionedManifest) C.RustBuffer {
	return LowerIntoRustBuffer[[]VersionedManifest](c, value)
}

func (c FfiConverterSequenceVersionedManifest) LowerExternal(value []VersionedManifest) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[[]VersionedManifest](c, value))
}

func (c FfiConverterSequenceVersionedManifest) Write(writer io.Writer, value []VersionedManifest) {
	if len(value) > math.MaxInt32 {
		panic("[]VersionedManifest is too large to fit into Int32")
	}

	writeInt32(writer, int32(len(value)))
	for _, item := range value {
		FfiConverterVersionedManifestINSTANCE.Write(writer, item)
	}
}

type FfiDestroyerSequenceVersionedManifest struct{}

func (FfiDestroyerSequenceVersionedManifest) Destroy(sequence []VersionedManifest) {
	for _, value := range sequence {
		FfiDestroyerVersionedManifest{}.Destroy(value)
	}
}

type FfiConverterSequenceCacheTarget struct{}

var FfiConverterSequenceCacheTargetINSTANCE = FfiConverterSequenceCacheTarget{}

func (c FfiConverterSequenceCacheTarget) Lift(rb RustBufferI) []CacheTarget {
	return LiftFromRustBuffer[[]CacheTarget](c, rb)
}

func (c FfiConverterSequenceCacheTarget) Read(reader io.Reader) []CacheTarget {
	length := readInt32(reader)
	if length == 0 {
		return nil
	}
	result := make([]CacheTarget, 0, length)
	for i := int32(0); i < length; i++ {
		result = append(result, FfiConverterCacheTargetINSTANCE.Read(reader))
	}
	return result
}

func (c FfiConverterSequenceCacheTarget) Lower(value []CacheTarget) C.RustBuffer {
	return LowerIntoRustBuffer[[]CacheTarget](c, value)
}

func (c FfiConverterSequenceCacheTarget) LowerExternal(value []CacheTarget) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[[]CacheTarget](c, value))
}

func (c FfiConverterSequenceCacheTarget) Write(writer io.Writer, value []CacheTarget) {
	if len(value) > math.MaxInt32 {
		panic("[]CacheTarget is too large to fit into Int32")
	}

	writeInt32(writer, int32(len(value)))
	for _, item := range value {
		FfiConverterCacheTargetINSTANCE.Write(writer, item)
	}
}

type FfiDestroyerSequenceCacheTarget struct{}

func (FfiDestroyerSequenceCacheTarget) Destroy(sequence []CacheTarget) {
	for _, value := range sequence {
		FfiDestroyerCacheTarget{}.Destroy(value)
	}
}

type FfiConverterSequenceSourceId struct{}

var FfiConverterSequenceSourceIdINSTANCE = FfiConverterSequenceSourceId{}

func (c FfiConverterSequenceSourceId) Lift(rb RustBufferI) []SourceId {
	return LiftFromRustBuffer[[]SourceId](c, rb)
}

func (c FfiConverterSequenceSourceId) Read(reader io.Reader) []SourceId {
	length := readInt32(reader)
	if length == 0 {
		return nil
	}
	result := make([]SourceId, 0, length)
	for i := int32(0); i < length; i++ {
		result = append(result, FfiConverterSourceIdINSTANCE.Read(reader))
	}
	return result
}

func (c FfiConverterSequenceSourceId) Lower(value []SourceId) C.RustBuffer {
	return LowerIntoRustBuffer[[]SourceId](c, value)
}

func (c FfiConverterSequenceSourceId) LowerExternal(value []SourceId) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[[]SourceId](c, value))
}

func (c FfiConverterSequenceSourceId) Write(writer io.Writer, value []SourceId) {
	if len(value) > math.MaxInt32 {
		panic("[]SourceId is too large to fit into Int32")
	}

	writeInt32(writer, int32(len(value)))
	for _, item := range value {
		FfiConverterSourceIdINSTANCE.Write(writer, item)
	}
}

type FfiDestroyerSequenceSourceId struct{}

func (FfiDestroyerSequenceSourceId) Destroy(sequence []SourceId) {
	for _, value := range sequence {
		FfiDestroyerSourceId{}.Destroy(value)
	}
}

type FfiConverterSequenceWriteOp struct{}

var FfiConverterSequenceWriteOpINSTANCE = FfiConverterSequenceWriteOp{}

func (c FfiConverterSequenceWriteOp) Lift(rb RustBufferI) []WriteOp {
	return LiftFromRustBuffer[[]WriteOp](c, rb)
}

func (c FfiConverterSequenceWriteOp) Read(reader io.Reader) []WriteOp {
	length := readInt32(reader)
	if length == 0 {
		return nil
	}
	result := make([]WriteOp, 0, length)
	for i := int32(0); i < length; i++ {
		result = append(result, FfiConverterWriteOpINSTANCE.Read(reader))
	}
	return result
}

func (c FfiConverterSequenceWriteOp) Lower(value []WriteOp) C.RustBuffer {
	return LowerIntoRustBuffer[[]WriteOp](c, value)
}

func (c FfiConverterSequenceWriteOp) LowerExternal(value []WriteOp) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[[]WriteOp](c, value))
}

func (c FfiConverterSequenceWriteOp) Write(writer io.Writer, value []WriteOp) {
	if len(value) > math.MaxInt32 {
		panic("[]WriteOp is too large to fit into Int32")
	}

	writeInt32(writer, int32(len(value)))
	for _, item := range value {
		FfiConverterWriteOpINSTANCE.Write(writer, item)
	}
}

type FfiDestroyerSequenceWriteOp struct{}

func (FfiDestroyerSequenceWriteOp) Destroy(sequence []WriteOp) {
	for _, value := range sequence {
		FfiDestroyerWriteOp{}.Destroy(value)
	}
}

type FfiConverterMapStringString struct{}

var FfiConverterMapStringStringINSTANCE = FfiConverterMapStringString{}

func (c FfiConverterMapStringString) Lift(rb RustBufferI) map[string]string {
	return LiftFromRustBuffer[map[string]string](c, rb)
}

func (_ FfiConverterMapStringString) Read(reader io.Reader) map[string]string {
	result := make(map[string]string)
	length := readInt32(reader)
	for i := int32(0); i < length; i++ {
		key := FfiConverterStringINSTANCE.Read(reader)
		value := FfiConverterStringINSTANCE.Read(reader)
		result[key] = value
	}
	return result
}

func (c FfiConverterMapStringString) Lower(value map[string]string) C.RustBuffer {
	return LowerIntoRustBuffer[map[string]string](c, value)
}

func (c FfiConverterMapStringString) LowerExternal(value map[string]string) ExternalCRustBuffer {
	return RustBufferFromC(LowerIntoRustBuffer[map[string]string](c, value))
}

func (_ FfiConverterMapStringString) Write(writer io.Writer, mapValue map[string]string) {
	if len(mapValue) > math.MaxInt32 {
		panic("map[string]string is too large to fit into Int32")
	}

	writeInt32(writer, int32(len(mapValue)))
	for key, value := range mapValue {
		FfiConverterStringINSTANCE.Write(writer, key)
		FfiConverterStringINSTANCE.Write(writer, value)
	}
}

type FfiDestroyerMapStringString struct{}

func (_ FfiDestroyerMapStringString) Destroy(mapValue map[string]string) {
	for key, value := range mapValue {
		FfiDestroyerString{}.Destroy(key)
		FfiDestroyerString{}.Destroy(value)
	}
}

const (
	uniffiRustFuturePollReady      int8 = 0
	uniffiRustFuturePollMaybeReady int8 = 1
)

type rustFuturePollFunc func(C.uint64_t, C.UniffiRustFutureContinuationCallback, C.uint64_t)
type rustFutureCompleteFunc[T any] func(C.uint64_t, *C.RustCallStatus) T
type rustFutureFreeFunc func(C.uint64_t)

//export slatedb_uniffiFutureContinuationCallback
func slatedb_uniffiFutureContinuationCallback(data C.uint64_t, pollResult C.int8_t) {
	h := cgo.Handle(uintptr(data))
	waiter := h.Value().(chan int8)
	waiter <- int8(pollResult)
}

func uniffiRustCallAsync[E any, T any, F any](
	errConverter BufReader[E],
	completeFunc rustFutureCompleteFunc[F],
	liftFunc func(F) T,
	rustFuture C.uint64_t,
	pollFunc rustFuturePollFunc,
	freeFunc rustFutureFreeFunc,
) (T, E) {
	defer freeFunc(rustFuture)

	pollResult := int8(-1)
	waiter := make(chan int8, 1)

	chanHandle := cgo.NewHandle(waiter)
	defer chanHandle.Delete()

	for pollResult != uniffiRustFuturePollReady {
		pollFunc(
			rustFuture,
			(C.UniffiRustFutureContinuationCallback)(C.slatedb_uniffiFutureContinuationCallback),
			C.uint64_t(chanHandle),
		)
		pollResult = <-waiter
	}

	var goValue T
	ffiValue, err := rustCallWithError(errConverter, func(status *C.RustCallStatus) F {
		return completeFunc(rustFuture, status)
	})
	if value := reflect.ValueOf(err); value.IsValid() && !value.IsZero() {
		return goValue, err
	}
	return liftFunc(ffiValue), err
}

//export slatedb_uniffiFreeGorutine
func slatedb_uniffiFreeGorutine(data C.uint64_t) {
	handle := cgo.Handle(uintptr(data))
	defer handle.Delete()

	guard := handle.Value().(chan struct{})
	guard <- struct{}{}
}

// Installs SlateDB logging exactly once for the current process.
//
// If `callback` is provided, log records are forwarded to it. Otherwise logs
// are written to standard error using the default tracing formatter.
func InitLogging(level LogLevel, callback *LogCallback) error {
	_, _uniffiErr := rustCallWithError[*Error](FfiConverterError{}, func(_uniffiStatus *C.RustCallStatus) bool {
		C.uniffi_slatedb_uniffi_fn_func_init_logging(FfiConverterLogLevelINSTANCE.Lower(level), FfiConverterOptionalLogCallbackINSTANCE.Lower(callback), _uniffiStatus)
		return false
	})
	return _uniffiErr.AsError()
}
