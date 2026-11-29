package com.dell.spt.storage.driver.coop.nio.fs;

import com.dell.spt.base.data.DataCorruptionException;
import com.dell.spt.base.data.DataSizeException;
import com.dell.spt.base.item.DataItem;
import com.dell.spt.base.item.ItemNamePaths;
import com.dell.spt.base.item.op.Operation;
import com.dell.spt.base.item.op.data.DataOperation;
import com.dell.spt.base.logging.LogUtil;
import com.dell.spt.base.logging.Loggers;
import com.github.akurilov.commons.collection.Range;
import com.github.akurilov.commons.system.DirectMemUtil;
import org.apache.logging.log4j.Level;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.ReadableByteChannel;
import java.nio.channels.SeekableByteChannel;
import java.nio.file.Path;
import java.util.BitSet;
import java.util.List;

import static com.dell.spt.base.item.DataItem.rangeCount;
import static com.dell.spt.base.item.DataItem.rangeOffset;
import static com.dell.spt.storage.driver.coop.nio.fs.FsConstants.FS;
import static com.dell.spt.storage.driver.coop.nio.fs.FsConstants.FS_PROVIDER;
import static com.dell.spt.storage.driver.coop.nio.fs.FsConstants.READ_OPEN_OPT;

public interface FileIoHelper {

	static <I extends DataItem, O extends DataOperation<I>> boolean invokeCreate(
					final I fileItem, final O op, final FileChannel dstChannel) throws IOException {
		long countBytesDone = op.countBytesDone();
		final long contentSize = fileItem.size();
		if (countBytesDone < contentSize && Operation.Status.ACTIVE.equals(op.status())) {
			countBytesDone += fileItem.writeToFileChannel(dstChannel, contentSize - countBytesDone);
			op.countBytesDone(countBytesDone);
		}
		return countBytesDone >= contentSize;
	}

	static <I extends DataItem, O extends DataOperation<I>> boolean invokeCopy(
					final I fileItem, final O op, final FileChannel srcChannel, final FileChannel dstChannel) throws IOException {
		long countBytesDone = op.countBytesDone();
		final long contentSize = fileItem.size();
		if (countBytesDone < contentSize && Operation.Status.ACTIVE.equals(op.status())) {
			final long n = srcChannel.transferTo(countBytesDone, contentSize - countBytesDone, dstChannel);
			countBytesDone += n;
			op.countBytesDone(countBytesDone);
			// Only a pass that ended short of the item's size gets here. At the end of the source
			// transferTo returns 0, never -1, so without this test the copy would be invoked forever.
			if (countBytesDone < contentSize && n == 0 && srcChannel.size() <= countBytesDone) {
				op.status(Operation.Status.RESP_FAIL_CORRUPT);
				Loggers.MSG.debug(
								"{}: content size mismatch, expected: {}, actual: {}", fileItem.name(), contentSize,
								countBytesDone);
			}
		}
		return countBytesDone >= contentSize;
	}

	static void markDataResponseStartedOnRead(final DataOperation<?> op, final int bytesRead) {
		if (bytesRead > 0 && op.respDataTimeStart() == 0 && op.reqTimeDone() > 0) {
			try {
				op.startDataResponse();
			} catch (final IllegalStateException e) {
				Loggers.MSG.debug("{}: failed to mark READ data response start", op, e);
			}
		}
	}

	static <I extends DataItem, O extends DataOperation<I>> boolean invokeReadAndVerify(
					final I fileItem, final O op, final ReadableByteChannel srcChannel) throws DataSizeException, DataCorruptionException, IOException {
		long countBytesDone = op.countBytesDone();
		final long contentSize = fileItem.size();
		if (countBytesDone < contentSize) {
			if (fileItem.isUpdated()) {
				final DataItem currRange = op.currRange();
				final int nextRangeIdx = op.currRangeIdx() + 1;
				final long nextRangeOffset = rangeOffset(nextRangeIdx);
				if (currRange != null) {
					final ByteBuffer inBuff = DirectMemUtil.getThreadLocalReusableBuff(
									nextRangeOffset - countBytesDone);
					final int n = srcChannel.read(inBuff);
					if (n < 0) {
						throw new DataSizeException(contentSize, countBytesDone);
					} else {
						markDataResponseStartedOnRead(op, n);
						inBuff.flip();
						currRange.verify(inBuff);
						currRange.position(currRange.position() + n);
						countBytesDone += n;
						if (countBytesDone == nextRangeOffset) {
							op.currRangeIdx(nextRangeIdx);
						}
					}
				} else {
					throw new AssertionError("Null data range");
				}
			} else {
				final ByteBuffer inBuff = DirectMemUtil.getThreadLocalReusableBuff(contentSize - countBytesDone);
				final int n = srcChannel.read(inBuff);
				if (n < 0) {
					throw new DataSizeException(contentSize, countBytesDone);
				} else {
					markDataResponseStartedOnRead(op, n);
					inBuff.flip();
					fileItem.verify(inBuff);
					fileItem.position(fileItem.position() + n);
					countBytesDone += n;
				}
			}
			op.countBytesDone(countBytesDone);
		}
		return countBytesDone >= contentSize;
	}

	static <I extends DataItem, O extends DataOperation<I>> boolean invokeReadAndVerifyRandomRanges(
					final I fileItem, final O op, final SeekableByteChannel srcChannel, final BitSet maskRangesPair[]) throws DataSizeException, DataCorruptionException, IOException {
		long countBytesDone = op.countBytesDone();
		final long rangesSizeSum = op.markedRangesSize();
		if (rangesSizeSum > 0 && rangesSizeSum > countBytesDone) {
			DataItem range2read;
			int currRangeIdx;
			while (true) {
				currRangeIdx = op.currRangeIdx();
				if (currRangeIdx < rangeCount(fileItem.size())) {
					if (maskRangesPair[0].get(currRangeIdx) || maskRangesPair[1].get(currRangeIdx)) {
						range2read = op.currRange();
						if (Loggers.MSG.isTraceEnabled()) {
							Loggers.MSG.trace(
											"Load operation: {}, Range index: {}, size: {}, internal position: {}, " +
															"Done byte count: {}",
											op.toString(), currRangeIdx, range2read.size(), range2read.position(), countBytesDone);
						}
						break;
					} else {
						op.currRangeIdx(++currRangeIdx);
					}
				} else {
					op.countBytesDone(rangesSizeSum);
					return true;
				}
			}
			final long currRangeSize = range2read.size();
			final long currPos = rangeOffset(currRangeIdx) + countBytesDone;
			srcChannel.position(currPos);
			final ByteBuffer inBuff = DirectMemUtil.getThreadLocalReusableBuff(currRangeSize - countBytesDone);
			final int n = srcChannel.read(inBuff);
			if (n < 0) {
				throw new DataSizeException(rangesSizeSum, countBytesDone);
			} else {
				markDataResponseStartedOnRead(op, n);
				inBuff.flip();
				try {
					range2read.verify(inBuff);
					range2read.position(range2read.position() + n);
					countBytesDone += n;
				} catch (final DataCorruptionException e) {
					// global offset = current channel position at read start + verification offset
					throw new DataCorruptionException(currPos + e.getOffset(), e.expected, e.actual);
				}
			}
			if (Loggers.MSG.isTraceEnabled()) {
				Loggers.MSG.trace(
								"Load operation: {}, Done bytes count: {}, Curr range size: {}", op.toString(), countBytesDone,
								range2read.size());
			}
			if (countBytesDone == currRangeSize && countBytesDone < rangesSizeSum) {
				op.currRangeIdx(currRangeIdx + 1);
				op.countBytesDone(0);
			} else {
				op.countBytesDone(countBytesDone);
			}
		}
		return rangesSizeSum <= 0 || rangesSizeSum <= countBytesDone;
	}

	static <I extends DataItem, O extends DataOperation<I>> boolean invokeReadAndVerifyFixedRanges(
					final I fileItem, final O op, final SeekableByteChannel srcChannel, final List<Range> fixedRanges) throws DataSizeException, DataCorruptionException, IOException {
		final long baseItemSize = fileItem.size();
		final long fixedRangesSizeSum = op.markedRangesSize();
		long countBytesDone = op.countBytesDone();
		// track bytes done within the current fixed range
		long rangeBytesDone = countBytesDone;
		long currOffset;
		long cellOffset;
		long cellEnd;
		if (fixedRangesSizeSum > 0 && fixedRangesSizeSum > countBytesDone) {
			Range fixedRange;
			DataItem currRange;
			int currFixedRangeIdx = op.currRangeIdx();
			long fixedRangeEnd;
			long fixedRangeSize;
			if (currFixedRangeIdx < fixedRanges.size()) {
				fixedRange = fixedRanges.get(currFixedRangeIdx);
				currOffset = fixedRange.getBeg();
				fixedRangeEnd = fixedRange.getEnd();
				if (currOffset == -1) {
					// last "rangeEnd" bytes
					currOffset = baseItemSize - fixedRangeEnd;
					fixedRangeSize = fixedRangeEnd;
				} else if (fixedRangeEnd == -1) {
					// start @ offset equal to "rangeBeg"
					fixedRangeSize = baseItemSize - currOffset;
				} else {
					fixedRangeSize = fixedRangeEnd - currOffset + 1;
				}
				// let (current offset = rangeBeg + rangeBytesDone)
				currOffset += rangeBytesDone;
				// find the internal data item's cell index which has:
				// (cell's offset <= current offset) && (cell's end > current offset)
				int n = rangeCount(currOffset + 1) - 1;
				cellOffset = rangeOffset(n);
				cellEnd = Math.min(baseItemSize, rangeOffset(n + 1));
				// get the found cell data item (updated or not)
				currRange = fileItem.slice(cellOffset, cellEnd - cellOffset);
				if (fileItem.isRangeUpdated(n)) {
					currRange.layer(fileItem.layer() + 1);
				}
				// set the cell data item internal position to (current offset - cell's offset)
				currRange.position(currOffset - cellOffset);
				srcChannel.position(currOffset);
				final ByteBuffer inBuff = DirectMemUtil.getThreadLocalReusableBuff(
								Math.min(fixedRangeSize - rangeBytesDone, currRange.size() - currRange.position()));
				final int m = srcChannel.read(inBuff);
				if (m < 0) {
					// expected more data within the fixed range
					throw new DataSizeException(fixedRangesSizeSum, rangeBytesDone);
				} else {
					markDataResponseStartedOnRead(op, m);
					inBuff.flip();
					try {
						currRange.verify(inBuff);
						currRange.position(currRange.position() + m);
						rangeBytesDone += m;
					} catch (final DataCorruptionException e) {
						// global offset = current absolute offset + verification offset
						throw new DataCorruptionException(currOffset + e.getOffset(), e.expected, e.actual);
					}
				}
				if (rangeBytesDone == fixedRangeSize) {
					// current byte range verification is finished
					if (currFixedRangeIdx == fixedRanges.size() - 1) {
						// current byte range was last in the list
						op.countBytesDone(fixedRangesSizeSum);
						return true;
					} else {
						op.currRangeIdx(currFixedRangeIdx + 1);
						rangeBytesDone = 0;
					}
				}
				op.countBytesDone(rangeBytesDone);
			} else {
				op.countBytesDone(fixedRangesSizeSum);
			}
		}
		return fixedRangesSizeSum <= 0 || fixedRangesSizeSum <= op.countBytesDone();
	}

	static <I extends DataItem, O extends DataOperation<I>> boolean invokeRead(
					final I fileItem, final O op, final ReadableByteChannel srcChannel) throws IOException {
		long countBytesDone = op.countBytesDone();
		final long contentSize = fileItem.size();
		int n;
		if (countBytesDone < contentSize) {
			n = srcChannel.read(DirectMemUtil.getThreadLocalReusableBuff(contentSize - countBytesDone));
			if (n < 0) {
				op.countBytesDone(countBytesDone);
				fileItem.size(countBytesDone);
				return true;
			} else {
				markDataResponseStartedOnRead(op, n);
				countBytesDone += n;
				op.countBytesDone(countBytesDone);
			}
		}
		return countBytesDone == contentSize;
	}

	static <I extends DataItem, O extends DataOperation<I>> boolean invokeReadRandomRanges(
					final I fileItem, final O op, final FileChannel srcChannel,
					final BitSet maskRangesPair[]) throws IOException {
		int n;
		long countBytesDone = op.countBytesDone();
		final long rangesSizeSum = op.markedRangesSize();
		if (rangesSizeSum > 0 && rangesSizeSum > countBytesDone) {
			DataItem range2read;
			int currRangeIdx;
			while (true) {
				currRangeIdx = op.currRangeIdx();
				if (currRangeIdx < rangeCount(fileItem.size())) {
					if (maskRangesPair[0].get(currRangeIdx) || maskRangesPair[1].get(currRangeIdx)) {
						range2read = op.currRange();
						break;
					} else {
						op.currRangeIdx(++currRangeIdx);
					}
				} else {
					op.countBytesDone(rangesSizeSum);
					return true;
				}
			}
			final long currRangeSize = range2read.size();
			n = srcChannel.read(
							DirectMemUtil.getThreadLocalReusableBuff(currRangeSize - countBytesDone),
							rangeOffset(currRangeIdx) + countBytesDone);
			if (n < 0) {
				op.countBytesDone(countBytesDone);
				return true;
			}
			markDataResponseStartedOnRead(op, n);
			countBytesDone += n;
			if (countBytesDone == currRangeSize && countBytesDone < rangesSizeSum) {
				op.currRangeIdx(currRangeIdx + 1);
				op.countBytesDone(0);
			} else {
				op.countBytesDone(countBytesDone);
			}
		}
		return rangesSizeSum <= 0 || rangesSizeSum <= countBytesDone;
	}

	static <I extends DataItem, O extends DataOperation<I>> boolean invokeReadFixedRanges(
					final I fileItem, final O op, final FileChannel srcChannel, final List<Range> byteRanges) throws IOException {
		int n;
		long countBytesDone = op.countBytesDone();
		final long baseItemSize = fileItem.size();
		final long rangesSizeSum = op.markedRangesSize();
		if (rangesSizeSum > 0 && rangesSizeSum > countBytesDone) {
			Range byteRange;
			int currRangeIdx = op.currRangeIdx();
			long rangeBeg;
			long rangeEnd;
			long rangeSize;
			if (currRangeIdx < byteRanges.size()) {
				byteRange = byteRanges.get(currRangeIdx);
				rangeBeg = byteRange.getBeg();
				rangeEnd = byteRange.getEnd();
				if (rangeBeg == -1) {
					// last "rangeEnd" bytes
					rangeBeg = baseItemSize - rangeEnd;
					rangeSize = rangeEnd;
				} else if (rangeEnd == -1) {
					// start @ offset equal to "rangeBeg"
					rangeSize = baseItemSize - rangeBeg;
				} else {
					rangeSize = rangeEnd - rangeBeg + 1;
				}
				n = srcChannel.read(
								DirectMemUtil.getThreadLocalReusableBuff(rangeSize - countBytesDone), rangeBeg + countBytesDone);
				if (n < 0) {
					op.countBytesDone(countBytesDone);
					return true;
				}
				markDataResponseStartedOnRead(op, n);
				countBytesDone += n;
				if (countBytesDone == rangeSize) {
					op.currRangeIdx(currRangeIdx + 1);
					op.countBytesDone(0);
				} else {
					op.countBytesDone(countBytesDone);
				}
			} else {
				op.countBytesDone(rangesSizeSum);
			}
		}
		return rangesSizeSum <= 0 || rangesSizeSum <= countBytesDone;
	}

	static <I extends DataItem, O extends DataOperation<I>> boolean invokeRandomRangesUpdate(
					final I fileItem, final O op, final FileChannel dstChannel) throws IOException {
		long countBytesDone = op.countBytesDone();
		final long updatingRangesSize = op.markedRangesSize();

		if (updatingRangesSize > 0) {
			if (updatingRangesSize > countBytesDone) {
				DataItem updatingRange;
				int currRangeIdx;
				while (true) {
					currRangeIdx = op.currRangeIdx();
					if (currRangeIdx < rangeCount(fileItem.size())) {
						updatingRange = op.currRangeUpdate();
						if (updatingRange == null) {
							op.currRangeIdx(++currRangeIdx);
						} else {
							break;
						}
					} else {
						op.countBytesDone(updatingRangesSize);
						return true;
					}
				}
				final long updatingRangeSize = updatingRange.size();
				if (Loggers.MSG.isTraceEnabled()) {
					Loggers.MSG.trace(
									"{}: set the file position = {} + {}", fileItem.name(), rangeOffset(currRangeIdx),
									countBytesDone);
				}
				dstChannel.position(rangeOffset(currRangeIdx) + countBytesDone);
				// A current-layer range slice is rebuilt at position 0 on each call, and a write stops at the
				// end of the data ring, so go on from where the last call stopped in this range.
				updatingRange.position(countBytesDone);
				countBytesDone += updatingRange.writeToFileChannel(dstChannel, updatingRangeSize - countBytesDone);
				if (Loggers.MSG.isTraceEnabled()) {
					Loggers.MSG.trace("{}: {} bytes written totally", fileItem.name(), countBytesDone);
				}
				if (countBytesDone == updatingRangeSize) {
					op.currRangeIdx(currRangeIdx + 1);
					op.countBytesDone(0);
				} else {
					op.countBytesDone(countBytesDone);
				}
			} else {
				fileItem.commitUpdatedRanges(op.markedRangesMaskPair());
				return true;
			}
		} else {
			fileItem.commitUpdatedRanges(op.markedRangesMaskPair());
			return true;
		}
		return false;
		//return updatingRangesSize <= 0 || updatingRangesSize <= countBytesDone;
	}

	static <I extends DataItem, O extends DataOperation<I>> boolean invokeFixedRangesUpdate(
					final I fileItem, final O op, final FileChannel dstChannel, final List<Range> byteRanges) throws IOException {

		final int rangeCount = byteRanges.size();
		final int currRangeIdx = op.currRangeIdx();
		if (currRangeIdx > rangeCount) {
			return true; // done before, and the size grew
		}
		// the recorded size changes only once the whole update is done, so a retry after a failure writes the same ranges
		final long baseItemSize = fileItem.size();
		if (currRangeIdx == 0 && isReversedListSummingToNothing(byteRanges, baseItemSize)) {
			return true;
		}
		// the size the current range sees: an N- or -N range after an append addresses the grown size
		long sizeBefore = baseItemSize;
		// the bytes of the ranges before the current one
		long bytesBefore = 0;
		long rangeBeg = 0;
		long rangeSize = 0;
		boolean currAppends = false;
		for (int i = 0; i <= currRangeIdx && i < rangeCount; i++) {
			final Range byteRange = byteRanges.get(i);
			final long beg = byteRange.getBeg();
			final long end = byteRange.getEnd();
			final long size = byteRange.getSize();
			currAppends = size != -1;
			if (size == -1) {
				// an overwrite keeps the recorded size, even when it reaches past the item's end
				if (beg == -1) {
					// last "end" bytes
					rangeBeg = sizeBefore - end;
					rangeSize = end;
				} else if (end == -1) {
					// from offset "beg"; nothing to write when it starts past the end
					rangeBeg = beg;
					rangeSize = Math.max(0, sizeBefore - beg);
				} else if (end < beg) {
					// a reversed range fails the update when it is reached, as its slice did before
					throw new IllegalArgumentException("Byte range " + beg + "-" + end + " ends before it starts");
				} else {
					rangeBeg = beg;
					rangeSize = end - beg + 1;
				}
				if (i < currRangeIdx) {
					bytesBefore += rangeSize;
				}
			} else {
				// append exactly "size" bytes to the end
				rangeBeg = sizeBefore;
				rangeSize = size;
				if (i < currRangeIdx) {
					bytesBefore += size;
					sizeBefore += size;
				}
			}
		}

		if (rangeSize > 0) {
			// the count is cumulative: the part before the current range's offset is the earlier ranges' bytes
			long rangeBytesDone = op.countBytesDone() - bytesBefore;
			if (rangeBytesDone < rangeSize) {
				final DataItem updatingRange = fileItem.slice(rangeBeg, rangeSize);
				updatingRange.position(rangeBytesDone);
				dstChannel.position(rangeBeg + rangeBytesDone);
				rangeBytesDone += updatingRange.writeToFileChannel(dstChannel, rangeSize - rangeBytesDone);
				op.countBytesDone(bytesBefore + rangeBytesDone);
				// the last range stays current once written: the next call finds its bytes counted and finishes
				if (rangeBytesDone == rangeSize && currRangeIdx + 1 < rangeCount) {
					op.currRangeIdx(currRangeIdx + 1);
				}
				return false;
			}
		} else if (currRangeIdx + 1 < rangeCount) {
			// nothing to write: skip the range; the last one finishes now
			op.currRangeIdx(currRangeIdx + 1);
			return false;
		}

		// the last range is written or has nothing to write: the update is done
		final long sizeWhenDone = currAppends ? sizeBefore + rangeSize : sizeBefore;
		if (sizeWhenDone != baseItemSize) {
			fileItem.size(sizeWhenDone);
			// a call after this one must not grow the size again
			op.currRangeIdx(rangeCount + 1);
		}
		return true;
	}

	/**
	 * Whether the list holds a reversed closed range (N1 &gt; N2) and its range sizes, each counted as
	 * {@link DataOperation#markedRangesSize()} counts it against the item's size before the update, add up to zero or
	 * less. Such an update has always been done at once, writing nothing; any other list with a reversed range fails
	 * once it reaches that range.
	 */
	private static boolean isReversedListSummingToNothing(final List<Range> byteRanges, final long itemSize) {
		boolean reversed = false;
		long sumSize = 0;
		for (int i = 0; i < byteRanges.size(); i++) {
			final Range byteRange = byteRanges.get(i);
			final long beg = byteRange.getBeg();
			final long end = byteRange.getEnd();
			final long size = byteRange.getSize();
			if (size != -1) {
				sumSize += size;
			} else if (beg == -1) {
				sumSize += end;
			} else if (end == -1) {
				sumSize += itemSize - beg;
			} else {
				reversed |= end < beg;
				sumSize += end - beg + 1;
			}
		}
		return reversed && sumSize <= 0;
	}

	static <I extends DataItem, O extends DataOperation<I>> boolean invokeOverwrite(
					final I fileItem, final O op, final FileChannel dstChannel) throws IOException {
		long countBytesDone = op.countBytesDone();
		if (countBytesDone == 0) {
			dstChannel.position(countBytesDone);
		}
		final long fileSize = fileItem.size();
		if (countBytesDone < fileSize && Operation.Status.ACTIVE.equals(op.status())) {
			countBytesDone += fileItem.writeToFileChannel(dstChannel, fileSize - countBytesDone);
			op.countBytesDone(countBytesDone);
		}
		return countBytesDone >= fileSize;
	}

	/** The source file of an item: its name alone when the name already holds the input path. */
	static Path srcFilePath(final String fileItemName, final String srcPath) {
		return ItemNamePaths.startsWithPath(fileItemName, srcPath)
						? FS.getPath(fileItemName)
						: FS.getPath(srcPath, fileItemName);
	}

	/**
	 * The source file of a copy, for a non-empty input path. A copy sent again has an item renamed
	 * under the output path, so it resolves the name its first attempt kept
	 * ({@link Operation#copySource()}); the first attempt has none yet and uses the item's name.
	 */
	static <I extends DataItem, O extends DataOperation<I>> Path copySrcFilePath(
					final O op, final String srcPath) {
		final String keptSource = op.copySource();
		return srcFilePath(keptSource != null ? keptSource : op.item().name(), srcPath);
	}

	static <I extends DataItem, O extends DataOperation<I>> FileChannel openSrcFile(final O op) {
		final String srcPath = op.srcPath();
		if (srcPath == null || srcPath.isEmpty()) {
			return null;
		}
		return openSrcFile(op, srcFilePath(op.item().name(), srcPath));
	}

	static <I extends DataItem, O extends DataOperation<I>> FileChannel openSrcFile(
					final O op, final Path srcFilePath) {
		try {
			return FS_PROVIDER.newFileChannel(srcFilePath, READ_OPEN_OPT);
		} catch (final IOException e) {
			LogUtil.exception(Level.WARN, e, "Failed to open the source channel for the path @ \"{}\"", srcFilePath);
			op.status(Operation.Status.FAIL_IO);
			return null;
		}
	}
}
