/*
 * Copyright 2014-2025 Real Logic Limited.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

import java.io.RandomAccessFile;
import java.nio.MappedByteBuffer;
import java.nio.channels.FileChannel;

import org.agrona.concurrent.UnsafeBuffer;
import org.agrona.concurrent.ringbuffer.OneToOneRingBuffer;
import org.agrona.concurrent.ringbuffer.RecordDescriptor;
import org.agrona.concurrent.ringbuffer.RingBufferDescriptor;

public final class OneToOneRingBufferInterop
{
    private static final int CONTROL_SIZE = 4096;
    private static final int MAGIC_OFFSET = 0;
    private static final int DIRECTION_OFFSET = 8;
    private static final int RING_LENGTH_OFFSET = 16;
    private static final int COUNT_OFFSET = 24;
    private static final int JAVA_ATTACHED_OFFSET = 32;
    private static final int GO_ATTACHED_OFFSET = 40;
    private static final int FULL_OBSERVED_OFFSET = 48;
    private static final int CONSUMER_RELEASE_OFFSET = 56;
    private static final int PRODUCER_DONE_OFFSET = 64;
    private static final int CONSUMER_DONE_OFFSET = 72;
    private static final int FEATURES_OFFSET = 80;

    private static final long MAGIC = 0x534e474c52494e47L;
    private static final long JAVA_IDENTITY = 0x4a41564132312L;
    private static final long GO_IDENTITY = 0x474f3231L;
    private static final long HEARTBEAT = 0x11223344556677L;
    private static final long JAVA_PRODUCES = 1;
    private static final long GO_PRODUCES = 2;

    private static final long FEATURE_WRITE = 1L << 0;
    private static final long FEATURE_EXACT_END = 1L << 1;
    private static final long FEATURE_WRAP = 1L << 2;
    private static final long FEATURE_CLAIM_COMMIT = 1L << 3;
    private static final long FEATURE_CLAIM_ABORT = 1L << 4;
    private static final long FEATURE_FULL = 1L << 5;

    private OneToOneRingBufferInterop()
    {
    }

    public static void main(final String[] args) throws Exception
    {
        if (args.length != 4)
        {
            throw new IllegalArgumentException("usage: <descriptor|produce|consume> <file> <ringLength> <controlOffset>");
        }

        final String mode = args[0];
        final int ringLength = Integer.parseInt(args[2]);
        final int controlOffset = Integer.parseInt(args[3]);
        try (RandomAccessFile file = new RandomAccessFile(args[1], "rw");
            FileChannel channel = file.getChannel())
        {
            final MappedByteBuffer mapped = channel.map(FileChannel.MapMode.READ_WRITE, 0, file.length());
            final UnsafeBuffer ringBuffer = new UnsafeBuffer(mapped, 0, ringLength);
            final UnsafeBuffer control = new UnsafeBuffer(mapped, controlOffset, CONTROL_SIZE);
            final OneToOneRingBuffer ring = new OneToOneRingBuffer(ringBuffer);

            switch (mode)
            {
                case "descriptor":
                    verifyDescriptor(ring, ringLength);
                    break;

                case "produce":
                    attach(control, JAVA_PRODUCES, ringLength);
                    produce(ring, control, control.getLong(COUNT_OFFSET));
                    break;

                case "consume":
                    attach(control, GO_PRODUCES, ringLength);
                    consume(ring, control, control.getLong(COUNT_OFFSET));
                    break;

                default:
                    throw new IllegalArgumentException("unknown mode: " + mode);
            }
        }
    }

    private static void verifyDescriptor(final OneToOneRingBuffer ring, final int ringLength)
    {
        require(RecordDescriptor.HEADER_LENGTH == 8, "record header length");
        require(RecordDescriptor.ALIGNMENT == 8, "record alignment");
        require(RingBufferDescriptor.TAIL_POSITION_OFFSET == 128, "tail offset");
        require(RingBufferDescriptor.HEAD_CACHE_POSITION_OFFSET == 256, "head cache offset");
        require(RingBufferDescriptor.HEAD_POSITION_OFFSET == 384, "head offset");
        require(RingBufferDescriptor.CORRELATION_COUNTER_OFFSET == 512, "correlation offset");
        require(RingBufferDescriptor.CONSUMER_HEARTBEAT_OFFSET == 640, "heartbeat offset");
        require(RingBufferDescriptor.TRAILER_LENGTH == 768, "trailer length");

        final int capacity = ringLength - RingBufferDescriptor.TRAILER_LENGTH;
        require(ring.capacity() == capacity, "capacity");
        require(ring.maxMsgLength() == capacity / 8, "max message length");
        require(ring.producerPosition() == 0, "initial producer position");
        require(ring.consumerPosition() == 0, "initial consumer position");
        require(ring.nextCorrelationId() == 0, "initial correlation id");
        ring.consumerHeartbeatTime(HEARTBEAT);
    }

    private static void attach(final UnsafeBuffer control, final long direction, final int ringLength)
    {
        require(control.getLong(MAGIC_OFFSET) == MAGIC, "control magic");
        require(control.getLong(DIRECTION_OFFSET) == direction, "direction");
        require(control.getLong(RING_LENGTH_OFFSET) == ringLength, "ring length");
        require(control.getLong(COUNT_OFFSET) >= 3_000_000, "message count");
        control.putLongRelease(JAVA_ATTACHED_OFFSET, JAVA_IDENTITY);
        await(control, GO_ATTACHED_OFFSET, GO_IDENTITY);
    }

    private static void produce(
        final OneToOneRingBuffer ring,
        final UnsafeBuffer control,
        final long count)
    {
        require(ring.nextCorrelationId() == 0, "producer initial correlation id");
        final byte[] payloadBytes = new byte[128];
        final UnsafeBuffer payload = new UnsafeBuffer(payloadBytes);
        long features = 0;
        boolean consumerReleased = false;

        for (long sequence = 0; sequence < count;)
        {
            final int length = payloadLength(sequence);
            fillPayload(payload, sequence, length);
            final long before = ring.producerPosition();
            boolean accepted = false;

            if (sequence % 101 == 0)
            {
                final int index = ring.tryClaim(7, length);
                if (index >= 0)
                {
                    ring.buffer().putBytes(index, payload, 0, length);
                    ring.abort(index);
                    accepted = true;
                    features |= FEATURE_CLAIM_ABORT;
                }
            }
            else if (sequence % 17 == 0)
            {
                final int index = ring.tryClaim(7, length);
                if (index >= 0)
                {
                    ring.buffer().putBytes(index, payload, 0, length);
                    ring.commit(index);
                    accepted = true;
                    features |= FEATURE_CLAIM_COMMIT;
                }
            }
            else
            {
                accepted = ring.write(7, payload, 0, length);
                if (accepted)
                {
                    features |= FEATURE_WRITE;
                }
            }

            final long after = ring.producerPosition();
            features |= positionFeatures(before, after, length, ring.capacity(), accepted);
            if (!accepted)
            {
                features |= FEATURE_FULL;
                control.putLongRelease(FULL_OBSERVED_OFFSET, 1);
                if (!consumerReleased)
                {
                    await(control, CONSUMER_RELEASE_OFFSET, 1);
                    consumerReleased = true;
                }
                continue;
            }
            sequence++;
        }

        require(consumerReleased, "producer observed full before consumer release");
        require(ring.nextCorrelationId() == 1, "producer final correlation id");
        control.putLongRelease(FEATURES_OFFSET, features);
        control.putLongRelease(PRODUCER_DONE_OFFSET, 1);
        await(control, CONSUMER_DONE_OFFSET, 1);
        require(ring.producerPosition() == ring.consumerPosition(), "final positions");
        require(ring.consumerHeartbeatTime() == HEARTBEAT, "consumer heartbeat");
    }

    private static void consume(
        final OneToOneRingBuffer ring,
        final UnsafeBuffer control,
        final long count)
    {
        await(control, FULL_OBSERVED_OFFSET, 1);
        ring.consumerHeartbeatTime(HEARTBEAT);
        control.putLongRelease(CONSUMER_RELEASE_OFFSET, 1);

        final long target = count - abortedCount(count);
        final long[] expected = { 0 };
        final long[] delivered = { 0 };
        while (delivered[0] < target)
        {
            final int read = ring.read((msgTypeId, buffer, index, length) ->
            {
                while (expected[0] < count && expected[0] % 101 == 0)
                {
                    expected[0]++;
                }
                require(msgTypeId == 7, "message type");
                final long sequence = buffer.getLong(index);
                require(sequence == expected[0], "sequence " + sequence + " expected " + expected[0]);
                require(length == payloadLength(sequence), "payload length");
                require(buffer.getLong(index + 8) == payloadChecksum(sequence, length), "checksum");
                for (int payloadIndex = 16; payloadIndex < length; payloadIndex++)
                {
                    final byte expectedByte = (byte)(sequence + (long)payloadIndex * 31);
                    require(buffer.getByte(index + payloadIndex) == expectedByte, "payload byte");
                }
                expected[0]++;
                delivered[0]++;
            }, 256);
            if (read == 0)
            {
                Thread.onSpinWait();
            }
        }

        if (expected[0] < count && expected[0] % 101 == 0)
        {
            expected[0]++;
        }
        require(expected[0] == count, "final sequence");
        control.putLongRelease(CONSUMER_DONE_OFFSET, 1);
        await(control, PRODUCER_DONE_OFFSET, 1);
        require(ring.producerPosition() == ring.consumerPosition(), "final positions");
        require(ring.consumerHeartbeatTime() == HEARTBEAT, "consumer heartbeat");
    }

    private static int payloadLength(final long sequence)
    {
        return 16 + (int)((sequence * 8) & 0x70);
    }

    private static long payloadChecksum(final long sequence, final int length)
    {
        return sequence ^ ((long)length << 32) ^ 0x5a17c0deL;
    }

    private static void fillPayload(final UnsafeBuffer payload, final long sequence, final int length)
    {
        payload.putLong(0, sequence);
        payload.putLong(8, payloadChecksum(sequence, length));
        for (int index = 16; index < length; index++)
        {
            payload.putByte(index, (byte)(sequence + (long)index * 31));
        }
    }

    private static long positionFeatures(
        final long before,
        final long after,
        final int length,
        final int capacity,
        final boolean accepted)
    {
        final long aligned = align(length + RecordDescriptor.HEADER_LENGTH, RecordDescriptor.ALIGNMENT);
        final long index = before & (capacity - 1L);
        long features = 0;
        if (accepted && after - before == aligned && index + aligned == capacity)
        {
            features |= FEATURE_EXACT_END;
        }
        if (after - before > aligned)
        {
            features |= FEATURE_WRAP;
        }
        return features;
    }

    private static int align(final int value, final int alignment)
    {
        return (value + alignment - 1) & -alignment;
    }

    private static long abortedCount(final long count)
    {
        return count <= 0 ? 0 : (count - 1) / 101 + 1;
    }

    private static void await(final UnsafeBuffer control, final int offset, final long expected)
    {
        while (control.getLongAcquire(offset) != expected)
        {
            Thread.onSpinWait();
        }
    }

    private static void require(final boolean condition, final String message)
    {
        if (!condition)
        {
            throw new IllegalStateException(message);
        }
    }
}
