/**
 * Подсчёт потерянных RTP-пакетов по полю sequence number (16-bit wrap).
 * @param {number|null} lastSeq предыдущий seq или null
 * @param {number} seq текущий seq
 * @returns {{ nextLast: number, lost: number }}
 */
function rtpSeqGapLoss(lastSeq, seq) {
  if (lastSeq == null) return { nextLast: seq & 0xffff, lost: 0 };
  const expected = (lastSeq + 1) & 0xffff;
  if (seq === expected) return { nextLast: seq & 0xffff, lost: 0 };
  const gap = (seq - expected + 0x10000) & 0xffff;
  if (gap > 0 && gap < 0x8000) return { nextLast: seq & 0xffff, lost: gap };
  return { nextLast: seq & 0xffff, lost: 0 };
}

module.exports = { rtpSeqGapLoss };
