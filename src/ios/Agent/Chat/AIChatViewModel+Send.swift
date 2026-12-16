//
//  AIChatViewModel+Send.swift
//  Minis - chat view model (Agent/Chat)
//
//  AIChatViewModel, starting a turn: send() (composer, programmatic prompts,
//  edit re-send, compaction gate, queueing while busy), retry() of the failed
//  iteration, resume() of an interrupted loop, and resumeUnansweredUserTurn
//  for a user turn that never got a reply. Each ends by running the agent
//  loop (AIChatViewModel+AgentLoop.swift).
//
//  Map of the AIChatViewModel files: AIChatViewModel.swift.
//

import AVFoundation
import Combine
import CryptoKit
import Foundation
import ImageIO
import SQLite3
import os.log

private let logger = AppLogger(category: "AIChatVM")

extension AIChatViewModel {
    // MARK: - Send Message

    /// - Parameter overrideText: [T-programmatic-prompt-no-composer] the prompt
    ///   to send, for callers that are not the composer (a job callback, a
    ///   scheduled trigger, the CLI, a Shortcut). nil — the user's own tap —
    ///   means "take the draft", and is the only case that clears it. Passing
    ///   the text here keeps a background turn from reading, overwriting, or
    ///   emptying whatever the user is typing at that moment.
    /// - Parameter overrideAttachments: [FIX-261018-07] the files that go with
    ///   `overrideText`. A programmatic send never reads, prunes or clears the
    ///   composer's `attachments` (the images the user has staged), and never
    ///   applies the user's pending message edit — before this, a scheduled
    ///   fire sent the user's staged images inside its own turn, emptied the
    ///   tray, and, mid-edit, cut the conversation at the edited message.
    func send(overrideText: String? = nil, overrideAttachments: [InputAttachment] = []) {
        // [SendPerf] A composer send was opened by performSend; any other
        // caller gets its own measurement, ended at the bottom of this sync path.
        let ownsSendPerf = SendPerf.beginIfIdle(origin: "send")
        defer { if ownsSendPerf { SendPerf.endSync() } }
        settlePendingStop(before: "send")  // [T-stop-cleanup-before-new-turn]
        SendPerf.step("settlePendingStop")
        // Read-only mode — cannot send messages
        guard remoteDeviceId == nil else { SendPerf.setOutcome("readOnly"); return }
        // Every `inputText = ""` below is guarded by this: the composer is
        // emptied only when the composer is what was sent.
        let usingComposer = overrideText == nil

        // [T-ios-retry-keyboard] A real send clears the retry origin, so the
        // flag can never leak from a retried turn into the next fresh one and
        // suppress a focus the user does want.
        turnStartedByRetry = false

        // [T-ios-photo-pick-placeholder] Drop any non-ready attachments (failed
        // photo loads, or a stray still-loading placeholder) so only fully-loaded
        // files are sent. `canSend` already blocks sending while anything loads,
        // so in practice this just prunes failed chips the user left in place.
        let pendingAttachments: [InputAttachment]
        if usingComposer {
            attachments.removeAll { $0.loadState != .ready }
            pendingAttachments = attachments
        } else {
            pendingAttachments = overrideAttachments.filter { $0.loadState == .ready }
        }

        // [T-paste-mediaref] The draft's `[Pasted#N]` literals are NO LONGER
        // expanded here. They now survive into agentHistory and the stored
        // message; the full text is inlined only when a request is built
        // (applyRequestImageBudget → expandPastedPlaceholdersForRequest) and
        // persisted as a compact `.mediaRef` (buildRawMessage).
        //
        // Why: expanding here put the whole paste into `parts_json` as one
        // giant `.text`, so every later render of that message had to typeset
        // it — the same super-linear CoreText cost behind the 50KB tool-result
        // and 1M-char paste-preview watchdog kills. The model still sees the
        // text inline at the same position; only the local storage differs.
        let text = (overrideText ?? inputText).trimmingCharacters(in: .whitespacesAndNewlines)
        #if DEBUG
        logger.info("🔑DRAFT [vm=\(self.vmInstanceId)] send() text=\(text.count)ch attachments=\(pendingAttachments.count) isProcessing=\(self.isProcessing) sessionId=\(self.sessionId ?? "nil") draftId=\(self.draftId ?? "nil") inputText='\(String(self.inputText.prefix(30)))'")
        #else
        logger.info("🔑DRAFT [vm=\(self.vmInstanceId)] send() text=\(text.count)ch attachments=\(pendingAttachments.count) isProcessing=\(self.isProcessing) sessionId=\(self.sessionId ?? "nil") draftId=\(self.draftId ?? "nil")")
        #endif
        guard !text.isEmpty || !pendingAttachments.isEmpty, !isProcessing else {
            logger.warning("🔑DRAFT [vm=\(self.vmInstanceId)] send() GUARD FAILED — text.isEmpty=\(text.isEmpty) attachments.isEmpty=\(pendingAttachments.isEmpty) isProcessing=\(self.isProcessing)")
            SendPerf.setOutcome("guardFailed")
            return
        }
        SendPerf.step("prepare", "attachments=\(pendingAttachments.count)")

        // Don't stop TTS here — let the previous reply finish playing. The stream
        // handler will clear the queue on the FIRST textDelta of the new reply, so
        // the old audio plays until actual new content starts arriving.
        resetReplyTTSEngine()
        // Re-arm the once-per-turn TTS clear: the agent loop creates a fresh
        // StreamResult per iteration, so the "stopped previous TTS" flag must
        // live HERE (per-send), not on the StreamResult — otherwise every loop
        // iteration's first textDelta re-cleared the queue and cut off the
        // previous iteration's still-playing speech mid-sentence.
        hasClearedTTSForCurrentTurn = false

        // [T-voice-mode-memory-refine-ios] The SEND commits the composer mode.
        // "voice" is recorded ONLY here — when a voice-composed message is
        // actually sent — so an accidental mic tap that never leads to a send
        // can't flip the default (mic-start no longer writes "voice"). A typed
        // send with no voice session records "text". Attachment-only sends say
        // nothing about typing. (text is also written eagerly on switch-to-text
        // in the composer; saveInputModePreference no-ops when unchanged.)
        if !text.isEmpty {
            SpeechRecognitionManager.saveInputModePreference(voiceUsedInComposition ? "voice" : "text")
        }
        SendPerf.step("resetTTS+inputMode")

        // [T-voice-correction-productionize] Harvest typed vocabulary from sent
        // messages (cold-start data for the voice corrector, design §3.3).
        // Fire-and-forget at background priority — buildIfNeeded() throttles
        // itself (1h min interval + batch threshold) and the write layer is
        // consent-gated (VoiceCorrectionCollectionConsent, default OFF), so
        // without opt-in this is a cheap early return.
        if !text.isEmpty {
            Task.detached(priority: .background) {
                await TypedVocabularyBuilder.shared.buildIfNeeded()
            }
        }
        SendPerf.step("typedVocabDispatch")

        // Check if context is near capacity
        if skipCompactCheck {
            skipCompactCheck = false
            SendPerf.step("skipCompactCheck")
        } else {
            // [T-ctx-trim-ladder] Trim first, so a request that fits after a
            // trim is neither compacted nor asked about. A tier that can never
            // compact (window under 64K) may collapse at once.
            let replan = replanTrim(site: "pre-send", allowCollapse: !contextPolicyAllowsAutoCompact())
            if replan != nil { SendPerf.noteReplanned() }
            SendPerf.step("replanTrim", "replanned=\(replan != nil) msgs=\(messages.count) agentHistory=\(agentHistory.count)")
            let contextCheck = checkContextBeforeSend()
            SendPerf.step("checkContextBeforeSend", "result=\(String(describing: contextCheck))")
            switch contextCheck {
            case .ok:
                break
            case .needsCompact:
                if sessionSource == "shortcut" || autoCompactSetting {
                    // Shortcut sessions can't show UI prompts; auto-compact
                    // opt-in [T-chat-auto-compact-opt-in] rides the same
                    // no-prompt path — compact and send without asking.
                    logger.info("[Context] Near capacity — auto-compacting (\(sessionSource == "shortcut" ? "shortcut session" : "autoCompactEnabled"))")
                    pendingSendText = text
                    pendingSendAttachments = pendingAttachments
                    pendingSendIsFromComposer = usingComposer
                    if usingComposer { inputText = ""; attachments = [] }
                    SendPerf.setOutcome("autoCompact")
                    compactAndSend()
                    return
                }
                pendingSendText = text
                pendingSendAttachments = pendingAttachments
                pendingSendIsFromComposer = usingComposer
                if usingComposer { inputText = ""; attachments = [] }
                showCompactBeforeSendPrompt = true
                logger.info("[Context] Near capacity — prompting user to compact before send")
                SendPerf.setOutcome("compactPrompt")
                return
            case .exhausted:
                if sessionSource == "shortcut" {
                    // Shortcut sessions can't show UI — set inline error
                    logger.info("[Context] Exhausted — shortcut session cannot continue")
                    let errMsg = ChatMessage(role: .assistant, content: "", blocks: [])
                    errMsg.error = AppLocalized("Context full. Start a new session to continue.")
                    messages.append(errMsg)
                    SendPerf.setOutcome("exhausted")
                    return
                }
                pendingSendText = text
                pendingSendAttachments = pendingAttachments
                pendingSendIsFromComposer = usingComposer
                if usingComposer { inputText = ""; attachments = [] }
                showContextExhaustedPrompt = true
                logger.info("[Context] Exhausted — prompting user to start new session or clear chat")
                SendPerf.setOutcome("exhaustedPrompt")
                return
            }
        }

        if !programmaticSilentTurn {
            Haptics.impact(.light)
        }
        autoRetryAttempt = 0
        autoRetryCountdown = 0
        canResume = false
        committedBlockCount = 0
        prevCommittedBlockCount = 0
        userDidCancel = false
        delegationResultsMuted = false
        stopKeepsBackgroundWork = false
        SendPerf.step("haptic+resetTurnState")

        if usingComposer { inputText = "" }
        SendPerf.step("clearInputText")

        // If editing a previous message, truncate conversation from that point first
        // [T-bubble-span] An edit is "delete from here" + an ordinary send:
        // cut the edited bubble (from its merged group's first bubble) and its
        // entry with the locator retry and delete use, then fall through and
        // send the new text as a new message. The edited row is never
        // rewritten in place, so the DB and sync see a plain delete + insert.
        // Only the composer's own send commits an edit: the edit IS the draft.
        if usingComposer, editingMessageIndex != nil {
            let editIdx = resolveEditedBubbleIndex()
            clearEditingState()
            if let editIdx {
                cutAtUserBubble(editIdx, keepBubble: false, site: "edit")
                // Phase B: agentHistory is no longer mutated by compact, so agentHistory.count
                // is 1:1 with the DB row count; passing it as keepCount is semantically correct.
                let persistedKeepCount = agentHistory.count
                let hasMarker = cachedLatestMarker != nil
                logger.info("[DeleteAfter] edit path: sid=\(sessionId?.prefix(8) ?? "nil") keepCount=\(persistedKeepCount) hasMarker=\(hasMarker)")
                if let sessionId {
                    Task { await ChatStore.shared.deleteMessagesAfter(sessionId: sessionId, keepCount: persistedKeepCount) }
                }
                rebuildToolSnapshotsFromMessages()
                logger.info("✏️ send() edit applied: truncated to \(self.messages.count) messages, \(self.agentHistory.count) history entries")
            } else {
                // Nothing to cut: the chat still shows whatever the model keeps,
                // so the new text simply goes out as a new message.
                logger.warning("[BubbleSpan] edit: edited bubble no longer found — sending as a new message")
            }
            SendPerf.step("applyEdit")
        }

        // Close any stale tool blocks still showing as streaming/running from a
        // previous interrupted response so the UI stops showing loading indicators.
        for msg in messages where msg.role == .assistant {
            for block in msg.blocks {
                if let status = block.toolStatus {
                    switch status {
                    case .streaming, .running:
                        block.toolStatus = .cancelled
                    default: break
                    }
                }
            }
        }

        SendPerf.step("closeStaleToolBlocks")

        // Note: toolSnapshots are NOT cleared here so the floating toolbar shows the full session history
        // [T-paste-live-bubble-card] The bubble text KEEPS the `[Pasted#N]`
        // literal (user requirement: the marker shows where the pasted content
        // sits in the message), and the bubble is BORN with its paste cards —
        // planned here synchronously, files written to the planned ids by
        // consumePastedDraft below. Attaching cards after the first render
        // never showed them on device.
        let pastePlanned = planPastedCards(for: text)
        let displayText = text.isEmpty && pendingAttachments.isEmpty ? "" : text
        let userMsg = ChatMessage(role: .user, content: displayText)
        userMsg.awaitingHistoryEntry = true  // [T-edit-anchor-link] cleared when the entry lands
        userMsg.attachments = pastePlanned.metas
        // [T-ios-user-attach-two-phase-birth] Attach the user's OWN selection before
        // the row is inserted, so the cell is born with its final height.
        //
        // The list's height estimator already prefers `attachments` and falls back to
        // `inputAttachments` (CollectionViewMessageListV3 ~3036 and ~3334), and the tile
        // block is pure geometry — `UserAttachmentTileMetrics.blockHeight(count:availableWidth:)`
        // takes only a COUNT and a width (tile 64pt, gap 6pt). Nothing in `AttachmentMeta`
        // (path / size / modified) feeds the height, so the count is fully known here and
        // never needed the file I/O below.
        //
        // Without this line the fallback always read 0: `attachments` is only assigned
        // after the copy/compress/upload pass (~2500), so the row was inserted as
        // text-only, estimated short, and grew a second time when the metas landed —
        // an UNDER-estimate, the harmful direction (f1304a3e1 measured est=48 at insert
        // vs est=118 some 350ms later). That two-phase birth is the race the mount-time
        // invalidations (988f67b8, 9be8058f) were added to chase; seeding here removes
        // the window itself rather than reacting to it. The later
        // `userMsg.attachments = attachmentMetas` then only adds metadata and no longer
        // changes the height.
        //
        // `enqueuePrompt` (AIChatViewModel+Misc ~72) has always done exactly this before
        // its own append; this is the send path catching up, not a new mechanism.
        userMsg.inputAttachments = pendingAttachments
        SendPerf.step("planPastedCards+buildMessage")
        messages.append(userMsg)
        SendPerf.noteUserMessage(userMsg.id, msgs: messages.count, agentHistory: agentHistory.count)
        SendPerf.step("messagesAppend", "msgs=\(messages.count)")

        // Snapshot and clear attachments synchronously so the UI clears immediately
        if usingComposer { clearAttachments() }
        SendPerf.step("clearAttachments")
        scrollToBottomSignal.send()
        SendPerf.step("scrollToBottomSignal")

        isProcessing = true
        errorMessage = nil
        SendPerf.step("isProcessingTrue")
        logger.info("🔄SESSION [vm=\(self.vmInstanceId)] send START session=\(self.sessionId ?? "nil")")

        // Ensure kernel is booted before running
        ensureKernelBooted()
        SendPerf.step("ensureKernelBooted")
        beginBackgroundProcessing()
        SendPerf.step("beginBackgroundProcessing")

        currentTask = Task { [weak self] in
            guard let self else { return }

            // Lazily create session before persisting anything
            await self.ensureSession(reason: .send)

            // Defensive: ensure tracker reflects the real session ID after draft→real migration.
            if let sid = self.sessionId, self.isProcessing {
                SessionActivityTracker.shared.setActive(sid, source: "vm=\(self.vmInstanceId) send/ensureSession draft→real")
            }

            // Copy attachment files to session uploads dir and build metadata
            let fm = FileManager.default
            let sid = self.sessionId ?? "unknown"
            let uploadsDir = Self.minisUploadsDir(for: sid)
            try? fm.createDirectory(at: uploadsDir, withIntermediateDirectories: true)

            let isoFormatter = ISO8601DateFormatter()
            isoFormatter.formatOptions = [.withInternetDateTime]
            let now = Date()
            let nowStr = isoFormatter.string(from: now)

            var attachmentMetas: [AttachmentMeta] = []
            var userParts: [AgentContentPart] = []

            // User attachments always take priority over history images — see
            // the same rationale in buildUserMessageParts. Stale history
            // images will be evicted by the trim pass before the next API
            // call.
            let inlineBudget = Self.kImageContextKeepCount
            var inlinedImages = 0
            // Cumulative BASE64 bytes of all inlined image payloads in this
            // message — i.e. the space they take in the request body, not
            // their decoded size ([T-image-budget-base64]). Once this passes
            // kMessageImageMaxBytes the remaining images are dropped to a text
            // placeholder instead of being base64-inlined.
            // T-imgsize-13b7d81c.
            var cumulativeImageBytes = 0

            logger.info("📎[SEND-ASYNC] Processing \(pendingAttachments.count) attachments, uploadsDir=\(uploadsDir.path), imageBudget=\(inlineBudget) byteBudget=\(Self.kMessageImageMaxBytes)")
            for (i, attachment) in pendingAttachments.enumerated() {
                let fileExists = fm.fileExists(atPath: attachment.cacheURL.path)
                logger.info("📎[SEND-ASYNC] attachment[\(i)] kind=\(String(describing: attachment.kind)) file=\(attachment.fileName) cacheExists=\(fileExists)")

                guard fileExists else {
                    logger.warning("📎[SEND-ASYNC]   FAILED — source missing at \(attachment.cacheURL.path)")
                    continue
                }

                // [T-ios-attachment-oom-bg-kill] Read file metadata (date + size)
                // WITHOUT loading the file into memory. Previously this did
                // `Data(contentsOf:)` on every attachment just to copy it to the
                // uploads dir and record its size — for a large attachment (e.g. a
                // 368 MB sysdiagnose) that spiked the app footprint by the file's
                // full size (~370 MB → ~690 MB total) for several seconds per send.
                // Backgrounding inside that window let iOS jetsam-SIGKILL the
                // process (it reclaims high-memory background apps first), which
                // looked like "the message stopped instantly / was never sent".
                let attrs = try? fm.attributesOfItem(atPath: attachment.cacheURL.path)
                // Preserve original file date if available (e.g. PHAsset creation date)
                let fileDate: Date = (attrs?[.modificationDate] as? Date) ?? now
                let fileSize = (attrs?[.size] as? Int) ?? 0

                let safeName = Self.uniqueFileName(for: attachment.fileName, in: uploadsDir)
                let destURL = uploadsDir.appendingPathComponent(safeName)
                // Stream the file on disk (near-zero RAM) instead of materializing
                // it as Data and writing it back out. copyItem won't overwrite, and
                // uniqueFileName already guarantees a fresh name, so no clobber.
                do {
                    try fm.copyItem(at: attachment.cacheURL, to: destURL)
                } catch {
                    logger.warning("📎[SEND-ASYNC]   FAILED to copy \(attachment.cacheURL.lastPathComponent) → \(destURL.path): \(error.localizedDescription)")
                    continue
                }
                try? fm.setAttributes([.creationDate: fileDate, .modificationDate: fileDate], ofItemAtPath: destURL.path)
                let linuxPath = "/var/minis/attachments/uploads/\(safeName)"
                let meta = AttachmentMeta(path: linuxPath, size: fileSize, modified: fileDate)
                attachmentMetas.append(meta)
                logger.info("📎[SEND-ASYNC]   saved \(safeName): \(fileSize) bytes → \(linuxPath)")

                // [T-ios-attachment-oom-bg-kill] Only IMAGES need the bytes in
                // memory (for resize/compress/inline below). Non-image attachments
                // are already persisted via the streaming copy above — never load
                // them into RAM. Images are small (camera/screenshot/photo), so
                // loading them here is bounded and safe.
                guard attachment.kind == .image else { continue }
                guard let data = try? Data(contentsOf: attachment.cacheURL) else {
                    logger.warning("📎[SEND-ASYNC]   image load failed (kept on disk) \(attachment.cacheURL.path)")
                    continue
                }

                // For images: send a resized + size-budgeted copy to the
                // model. Two budgets layered on top of the existing 20-image
                // count cap:
                //   1. Per-image: if the resize-to-2000px output is still
                //      over 5 MB, run the compressor ladder (smaller edges,
                //      lower JPEG quality) until it fits or until we've
                //      shrunk it as far as we usefully can.
                //   2. Per-message: cap cumulative inlined bytes at 20 MB.
                //      Once that's hit, remaining images fall through to
                //      the same text placeholder the count cap uses.
                // T-imgsize-13b7d81c.
                // (Reaching here implies .image — the non-image guard above
                // already `continue`d. Kept as an explicit guard for clarity.)
                if attachment.kind == .image {
                    if inlinedImages < inlineBudget {
                        // [T-image-real-seams] Resize, compressor ladder and MIME
                        // live in `inlineAttachmentImage(_:ext:route:)`, shared
                        // with the queued-prompt path (route .queue).
                        let ext = attachment.cacheURL.pathExtension.lowercased()
                        let inline = await MainActor.run { Self.inlineAttachmentImage(data, ext: ext, route: .send) }
                        let resized = inline.resized
                        let compressed = inline.final
                        let compressedB64 = Self.estimatedBase64Length(compressed.count)
                        let stillOversize = compressedB64 > Self.kPerImageMaxBytes
                        let wouldOverflowMessage = Self.attachmentImageOverflowsMessage(cumulativeImageBytes: cumulativeImageBytes, compressedB64: compressedB64)
                        if wouldOverflowMessage {
                            // Drop to placeholder rather than risk a 413 on
                            // the whole message — the user keeps the file on
                            // disk and can still reference it via shell tools.
                            let placeholder = Self.imagePlaceholderText(data: data, originalPath: linuxPath, snapshotPath: nil)
                            userParts.append(.text(placeholder))
                            logger.warning("📎[SEND-ASYNC]   image \(i) dropped to placeholder — cumulative \(cumulativeImageBytes) + this \(compressedB64) (base64 of \(compressed.count) raw) > \(Self.kMessageImageMaxBytes) message budget")
                        } else {
                            let mime = inline.mimeType
                            userParts.append(.text("[attached image: \(linuxPath)]"))
                            userParts.append(.imageData(data: compressed, mimeType: mime, linuxPath: linuxPath))
                            inlinedImages += 1
                            cumulativeImageBytes += compressedB64
                            logger.info("📎[SEND-ASYNC]   image \(inlinedImages)/\(inlineBudget) inlined: orig=\(data.count) resized=\(resized.count) final=\(compressed.count) base64=\(compressedB64) cumulative=\(cumulativeImageBytes)/\(Self.kMessageImageMaxBytes) mime=\(mime) stillOversize=\(stillOversize)")
                            if stillOversize {
                                logger.warning("📎[SEND-ASYNC]   image \(i) still over per-image budget after compression ladder — Provider may 413; sent anyway")
                            }
                        }
                    } else {
                        let placeholder = Self.imagePlaceholderText(data: data, originalPath: linuxPath, snapshotPath: nil)
                        userParts.append(.text(placeholder))
                        logger.info("📎[SEND-ASYNC]   image not inlined (count budget \(inlineBudget) exhausted), placeholder for \(linuxPath)")
                    }
                }
            }

            // Clean up cached attachment files now that data has been copied
            Self.cleanupAttachmentFiles(pendingAttachments)

            // Update ChatMessage with structured attachment metadata for UI display
            //
            // [T-ios-user-attach-mount-invalidate] THIRD mount site. 988f67b8
            // covered only the two queued-drain sites (both keyed on
            // `queuedPromptId`); this is the ORDINARY send path, and it has the
            // same two-phase birth: `messages.append(userMsg)` runs
            // synchronously before this Task, so the message is inserted
            // TEXT-ONLY and the tiles arrive here, one attachment-I/O later. If
            // the cell's first real self-size lands in that window it caches a
            // tile-less height, and without an invalidation pair the width-
            // matched cell cache (b4268586) plus the streaming-window
            // short-circuit (81e43b58) serve it for the rest of the turn —
            // the truncated bubble with a seemingly detached tile.
            //
            // Field report 2026-08-09 (image via the system share
            // sheet) reproduced exactly this on a build where `AttachMount` had
            // zero hits across the whole log: est=48 attachCount=0 at insert,
            // est=118 attachCount=1 some 350ms later, and no idx=0 real measure
            // in between. Share/voice sends widen the window precisely because
            // they do more attachment I/O — which 988f67b8's own message called
            // out while still leaving this site unpatched.
            await MainActor.run {
                // [T-paste-live-bubble-card] Keep the birth-time paste cards —
                // a plain assignment here would wipe them.
                userMsg.attachments = attachmentMetas + pastePlanned.metas
                if !attachmentMetas.isEmpty {
                    NotificationCenter.default.post(name: .minisUserAttachmentsMounted,
                                                    object: userMsg.id)
                }
            }

            // Build <user-attached-files> XML metadata for the model (no base64 data)
            if !attachmentMetas.isEmpty {
                var xml = "<user-attached-files>\n"
                for meta in attachmentMetas {
                    xml += "  <file path=\"\(meta.path)\" url=\"\(meta.minisURL)\" size=\"\(meta.size)\" modified=\"\(nowStr)\" />\n"
                }
                xml += "</user-attached-files>"
                userParts.append(.text(xml))
            }

            // Batch-reading tip when images were omitted
            let totalImageAttachments = pendingAttachments.filter { $0.kind == .image }.count
            if totalImageAttachments > inlinedImages {
                let omitted = totalImageAttachments - inlinedImages
                userParts.append(.text(
                    "<system-reminder>Only \(inlinedImages) of \(totalImageAttachments) images are inlined above."
                    + " The remaining \(omitted) are saved to disk — use read_image to view them."
                    + " To stay within the context image limit (\(Self.kImageContextKeepCount)),"
                    + " process images in batches: read a batch, analyze, then summarize your findings"
                    + " before reading the next batch.</system-reminder>"
                ))
            }

            // [T-paste-single-split] Expand `[Pasted#N]` literals HERE, at the
            // draft→AgentMessage boundary, so agentHistory always carries the
            // full pasted content and every downstream provider/compaction/
            // retry path is correct without a request-time expansion step.
            var pastedStoredParts: [String: [ContentPart]] = [:]
            if !text.isEmpty {
                if let consumed = await self.consumePastedDraft(text, sessionId: sid,
                                                               plannedFileIds: pastePlanned.plan) {
                    userParts.append(.text(consumed.modelText))
                    pastedStoredParts[consumed.modelText] = consumed.storedParts
                    // [T-paste-live-bubble-card] The bubble was born with the
                    // planned cards; this only reconciles ids the plan missed
                    // (a chip removed mid-send leaves a dead card at worst).
                    // Never added to attachmentMetas — the paste must not
                    // enter the <user-attached-files> XML the model reads.
                    let extra = consumed.liveCardMetas.filter { meta in
                        !pastePlanned.metas.contains(where: { $0.path == meta.path })
                    }
                    if !extra.isEmpty {
                        await MainActor.run {
                            userMsg.attachments.append(contentsOf: extra)
                            NotificationCenter.default.post(name: .minisUserAttachmentsMounted,
                                                            object: userMsg.id)
                        }
                    }
                } else {
                    userParts.append(.text(text))
                }
            }
            // [T-bubble-span] A Stop followed by an edit or delete-from-here
            // during the awaits above already removed this bubble (see
            // cutAtUserBubble); landing the entry now would put the removed
            // message back behind that cut. Drop this turn — whatever ran the
            // cut owns the session now, so nothing here (isProcessing, slot)
            // is touched.
            if self.abandonedPendingSendIds.remove(userMsg.id) != nil {
                logger.info("[BubbleSpan] send: bubble removed before its history entry landed — dropping the stale turn")
                return
            }
            var userMessage = AgentMessage(role: .user, parts: userParts)
            // [FIX-261029-09] The time the model is told, stored with the
            // prompt (not in the system prompt). Not in a sub agent's session,
            // and only when the last stamp is over 15 minutes old
            // (FIX-261029-22, sentTimeIfDue).
            // [FIX-261029-23] Never without user text (an image or file alone);
            // [FIX-261107-09] for a scheduled fire, the task's own prompt.
            let stampCallback = AgentCallback.parse(text)
            if !self.isHelper,
               UserMessageTime.hasText(UserMessageTime.stampText(text, callbackKind: stampCallback?.kind.rawValue,
                                                                 callbackBody: stampCallback?.body)),
               UserMessageTime.stamps(callbackKind: stampCallback?.kind.rawValue) {
                userMessage.sentTime = self.sentTimeIfDue()
            }
            self.agentHistory.append(userMessage)
            userMsg.historyAnchorId = userMessage.anchorId
            userMsg.awaitingHistoryEntry = false

            // Persist user message and write the DB id back into agentHistory so
            // compact can later resolve boundaries by id.
            // [T-bubble-span] Write back by anchor, not by index: a Stop + edit
            // or delete during this await can cut the entry, and the index
            // would then stamp the id onto whatever took its place.
            if let persistedId = await self.persistAgentMessage(userMessage, pastedParts: pastedStoredParts),
               let i = self.agentHistory.firstIndex(where: { $0.anchorId == userMessage.anchorId }) {
                self.agentHistory[i].dbMessageId = persistedId
            }

            // Wait for kernel to finish booting
            while self.kernelStatus == .booting {
                try? await Task.sleep(nanoseconds: 100_000_000) // 100ms
            }

            if case .failed(let msg) = self.kernelStatus {
                self.errorMessage = "Kernel not available: \(msg)"
                self.isProcessing = false
                self.endBackgroundProcessing()
                return
            }

            // Concurrency gate: wait for a processing slot
            guard let slotLease = await self.acquireSessionSlot(sid) else { return }
            defer { SessionConcurrencyManager.shared.release(slotLease) }

            do {
                try await self.runTurnLoop()
            } catch is CancellationError {
                logger.info("Agent loop cancelled")
                self.finishStoppedTurn()
            } catch {
                let rawDesc = String(describing: error)
                logger.warning("Agent loop error: \(rawDesc)")
                if let llmErr = error as? LLMError {
                    logger.warning("Agent loop LLMError detail: \(llmErr.errorDescription ?? "nil")")
                }
                if self.turnWasStopped {   // [T-stop-queued-cancel-error]
                    self.finishStoppedTurn()
                } else {
                    let displayDesc = Self.friendlyErrorMessage((error as? LocalizedError)?.errorDescription ?? rawDesc)
                    // [T-ios-retry-tool-blocks-invisible / T-stream-empty-banner-trace]
                    // Resolve the streaming assistant by the last ASSISTANT row,
                    // not messages.last. A queued .user message (enqueuePrompt
                    // appends one mid-tool) sits AFTER the candidate, so
                    // messages.last would be that user row — the error then fell
                    // through to the top red banner (vm.errorMessage) instead of
                    // attaching to the assistant bubble. Same root cause as the
                    // Stop-loses-content fix.
                    if let last = self.messages.last(where: { $0.role == .assistant }) {
                        last.error = displayDesc
                        last.blocks.removeAll { $0.kind == .text && $0.content.isEmpty }
                        // Cancel stale tool blocks left in streaming/running state
                        for block in last.blocks {
                            if case .streaming = block.toolStatus { block.toolStatus = .cancelled }
                            else if case .running = block.toolStatus { block.toolStatus = .cancelled }
                        }
                        Task { await self.persistErrorInfo(displayDesc) }  // [T-error-persist-ios]
                    } else {
                        self.reportTurnFailure(displayDesc)   // [T-ios-error-banner-lost]
                    }
                }
            }
            // If the user tapped Stop while the loop was finishing, still mark as interrupted.
            if self.userDidCancel { self.handleUserCancelledCleanup() }

            // [T-stop-with-queue-render-desync] Stop hands ownership to cancel():
            // it already set isProcessing=false / endBackgroundProcessing(), and
            // with queued prompts it spawned a fresh drain task that sets
            // isProcessing=true for the continued run. Running this epilogue from
            // the superseded task would drain concurrently and force
            // isProcessing=false mid-run — the chat stops rendering the live tool
            // loop while the preview bar / Live Activity keep updating.
            guard !Task.isCancelled else {
                logger.info("🔄SESSION [vm=\(self.vmInstanceId)] send epilogue skipped (task cancelled) session=\(self.sessionId ?? "nil")")
                return
            }

            await self.drainQueuedPrompts()

            // Refresh lastKnownDbSortOrder from the actual DB so iCloud sync
            // doesn't mistake our own persisted messages for remote ones.
            // The in-memory += 1 tracking can drift if messages are batched or retried.
            if let sid = self.sessionId {
                let dbMessages = await ChatStore.shared.loadMessages(sessionId: sid)
                self.lastKnownDbSortOrder = dbMessages.last?.sortOrder ?? self.lastKnownDbSortOrder
                self.lastKnownDbCount = dbMessages.count
                // T-baseline-hash-drift: also refresh lastKnownDbOrderHash —
                // otherwise reloadMessagesFromDB's hasReorderedMessages check
                // sees the old (pre-INSERT) hash vs the new (post-INSERT)
                // row set, flags a fake reorder, and fires loadSession()
                // (spinner ON ~460ms) on the next iCloud fetch notification.
                self.lastKnownDbOrderHash = Self.computeOrderHash(of: dbMessages)
            }

            logger.info("🔄SESSION [vm=\(self.vmInstanceId)] send DONE session=\(self.sessionId ?? "nil")")
            self.playCompletionHaptic()
            self.isProcessing = false
            self.endBackgroundProcessing()
        }
    }

    /// Retry the next agent loop iteration (continue from where the error occurred,
    /// keeping all previously completed tool blocks and conversation history).
    func retry() {
        settlePendingStop(before: "retry")  // [T-stop-cleanup-before-new-turn]
        guard !isProcessing else { return }
        guard let lastMsg = messages.last, lastMsg.role == .assistant else { return }

        // [T-ios-retry-keyboard] This turn exists because the user re-sent an
        // old failure, so its completion must not be treated as "a reply
        // arrived" by the auto-focus observer.
        turnStartedByRetry = true

        autoRetryAttempt = 0
        autoRetryCountdown = 0
        canResume = false
        userDidCancel = false
        delegationResultsMuted = false

        // [T-ios-stale-error-banner] The tail row's error used to be cleared
        // here; `clearSupersededErrors` above now does that for every row, not
        // just the last, because a rate-limit fallback appends a NEW carrier row
        // per failure and the earlier ones were never candidates for a
        // tail-only clear. The agentHistory-keyed persisted clear below is kept:
        // it targets the DB row this sweep cannot see.

        // [T-compact-retry-stale-status] Sweep any compact status row left by a
        // FAILED compaction before this retry runs.
        //
        // Those rows ("Compaction failed: …" / "Compaction cancelled.") are
        // in-memory only and describe one finished attempt. Only `compactBefore`
        // swept them, so after `compact → fail → retry` the notice stayed in the
        // transcript while the retried turn streamed underneath it — the chat
        // read as though a compaction were still pending or had just applied
        // here, which is what made a later compact look like it had already run
        // to this point. The retried turn is a fresh state; the old attempt's
        // status does not describe it.
        //
        // Deliberately does NOT touch `.compactDivider` rows or
        // `isCompactedHistory` flags: those record a compaction that genuinely
        // SUCCEEDED, and a failed compaction never sets them (compactBefore
        // returns at its failure branch well before the divider insert), so
        // there is no false "already compacted" state to unwind — only this
        // stale caption.
        clearCompactStatusRows()

        // [T-error-persist-retry-clear-ios] Also clear the PERSISTED error_info,
        // and do it BEFORE agentHistory.removeLast() below severs the only link
        // to the stalled row's dbMessageId. `lastMsg.error = nil` above only
        // clears the in-memory banner: the DB row written by persistErrorInfo at
        // stall time kept its error_info, because the resumed loop persists its
        // turns into NEW rows (the loop-end unconditional error write at
        // [T-error-persist-ios] edge #5 keys off the NEW persistedId, never the
        // orphaned old row). Observed on device (GH#181 family): a DeepSeek
        // stream died silently mid-turn (no finish/[DONE]), the 120s stall
        // watchdog fired and persisted the error, retry() resumed and the
        // conversation completed — but the next session load re-materialised
        // the stale banner from the DB, mid-way through a visibly finished
        // conversation (row: created==updated, untouched since the stall).
        if let staleDbId = agentHistory.last(where: { $0.role == .assistant && $0.dbMessageId != nil })?.dbMessageId {
            Task { await ChatStore.shared.updateMessageErrorInfo(messageId: staleDbId, errorInfo: nil) }
            logger.info("[ErrorPersist] retry() clearing persisted error_info on msg=\(staleDbId.prefix(8))")
        }

        // Remove blocks from the incomplete/interrupted iteration.
        // committedBlockCount tracks how many blocks were fully committed before the
        // interruption. Anything beyond that is partial streaming content that should
        // be discarded so the retry starts cleanly from the last committed state.
        //
        // [T-ios-retry-wipes-prior-text] Use clearUncommittedStreamTail instead of a
        // blind `removeSubrange(committedBlockCount...)`. committedBlockCount is a
        // shared instance property; error-interrupted (non-cancel) paths don't update
        // it, so on retry it can LAG behind the message's actual committed+persisted
        // block count. A blind removeSubrange then wipes already-committed non-empty
        // text/terminal-tool blocks the user had on screen (the "retry makes all prior
        // output vanish" report; DB intact since retry only mutates the in-memory
        // array). The shared helper drops only the uncommitted tail's partial text +
        // streaming/running tools and ALWAYS keeps non-empty text and terminal tool
        // results — identical to the blind trim in the normal case (tail is empty/
        // partial text + in-flight tools), but it never removes committed output.
        AppLogger(category: "RetryDiag").info("[RetryDiag] retry() pre-trim committedBlockCount=\(self.committedBlockCount) blocks=\(lastMsg.blocks.count) kinds=[\(lastMsg.blocks.map { $0.kind == .text ? "t\($0.content.isEmpty ? "0" : "\($0.content.count)")" : "tool(\($0.toolStatus.map { String(describing: $0) } ?? "nil"))" }.joined(separator: ","))]")
        Self.clearUncommittedStreamTail(lastMsg, committedBlockCount: committedBlockCount)
        // Also remove any trailing empty text blocks left by prior iterations
        lastMsg.blocks.removeAll { $0.kind == .text && $0.content.isEmpty }

        // Roll back only the last failed assistant entry from conversation history.
        // The history at this point looks like:
        //   ... user(tool_results) assistant(failed/partial)
        // We need to remove just the trailing assistant entry so the API call retries
        // with the tool results as the last message.
        if agentHistory.last?.role == .assistant {
            agentHistory.removeLast()
        }

        // Clean orphaned tool_results that reference tool_uses no longer in history.
        // This fixes API 400: "unexpected tool_use_id found in tool_result blocks"
        // which occurs after partial cancellation or interrupted streaming.
        var allRetryToolUseIds = Set<String>()
        for msg in agentHistory { for part in msg.parts {
            if case .toolUse(let id, _, _, _) = part { allRetryToolUseIds.insert(id) }
        }}
        for i in (0..<agentHistory.count).reversed() {
            guard agentHistory[i].role == .user else { continue }
            let cleaned = agentHistory[i].parts.filter { part in
                if case .toolResult(let id, _, _, _, _, _, _, _, _) = part { return allRetryToolUseIds.contains(id) }
                return true
            }
            if cleaned.isEmpty { agentHistory.remove(at: i) }
            else if cleaned.count < agentHistory[i].parts.count {
                agentHistory[i].parts = cleaned  // [T-history-rebuild-keeps-ids] keep dbMessageId
            }
        }

        // [T-ios-stale-error-banner] Was a bare `errorMessage = nil`, which cleared
        // only the transient top banner. The row-attached error cards (and their
        // persisted error_info) stayed in the transcript while the continued turn
        // streamed underneath them. Runs BEFORE the index is captured: the sweep
        // can remove empty carrier rows, which would shift `messages.count`.
        clearSupersededErrors(reason: "retry", keeping: lastMsg)
        let existingMsgIdx = messages.count - 1
        let existingBlockCount = lastMsg.blocks.count
        isProcessing = true
        isNearBottom = true
        forceScrollToBottom.send()

        ensureKernelBooted()
        beginBackgroundProcessing()

        currentTask = Task { [weak self] in
            guard let self else { return }

            while self.kernelStatus == .booting {
                try? await Task.sleep(nanoseconds: 100_000_000)
            }
            if case .failed(let msg) = self.kernelStatus {
                self.errorMessage = "Kernel not available: \(msg)"
                self.isProcessing = false
                self.endBackgroundProcessing()
                return
            }

            // Concurrency gate: wait for a processing slot
            let retrySid = self.sessionId ?? "unknown"
            guard let slotLease = await self.acquireSessionSlot(retrySid) else { return }
            defer { SessionConcurrencyManager.shared.release(slotLease) }

            do {
                try await self.runTurnLoop(resumingAt: existingMsgIdx, committedBlocks: existingBlockCount)
            } catch is CancellationError {
                logger.info("Agent loop cancelled (retry)")
                self.finishStoppedTurn()
            } catch {
                let rawDesc = String(describing: error)
                logger.warning("Agent loop error (retry): \(rawDesc)")
                if let llmErr = error as? LLMError {
                    logger.warning("Agent loop LLMError detail: \(llmErr.errorDescription ?? "nil")")
                }
                if self.turnWasStopped {   // [T-stop-queued-cancel-error]
                    self.finishStoppedTurn()
                } else {
                    let displayDesc = Self.friendlyErrorMessage((error as? LocalizedError)?.errorDescription ?? rawDesc)
                    // [T-ios-retry-tool-blocks-invisible / T-stream-empty-banner-trace]
                    // Resolve the streaming assistant by the last ASSISTANT row,
                    // not messages.last. A queued .user message (enqueuePrompt
                    // appends one mid-tool) sits AFTER the candidate, so
                    // messages.last would be that user row — the error then fell
                    // through to the top red banner (vm.errorMessage) instead of
                    // attaching to the assistant bubble. Same root cause as the
                    // Stop-loses-content fix.
                    if let last = self.messages.last(where: { $0.role == .assistant }) {
                        last.error = displayDesc
                        Task { await self.persistErrorInfo(displayDesc) }  // [T-error-persist-ios]
                        last.blocks.removeAll { $0.kind == .text && $0.content.isEmpty }
                        for block in last.blocks {
                            if case .streaming = block.toolStatus { block.toolStatus = .cancelled }
                            else if case .running = block.toolStatus { block.toolStatus = .cancelled }
                        }
                    } else {
                        self.reportTurnFailure(displayDesc)   // [T-ios-error-banner-lost]
                    }
                }
            }
            if self.userDidCancel { self.handleUserCancelledCleanup() }
            // [T-stop-with-queue-render-desync] See send(): Stop's cancel() owns
            // state teardown; a superseded task must not drain or flip isProcessing.
            guard !Task.isCancelled else {
                logger.info("🔄SESSION [vm=\(self.vmInstanceId)] retry epilogue skipped (task cancelled) session=\(self.sessionId ?? "nil")")
                return
            }
            await self.drainQueuedPrompts()
            logger.info("🔄SESSION [vm=\(self.vmInstanceId)] retry DONE session=\(self.sessionId ?? "nil")")
            self.playCompletionHaptic()
            self.isProcessing = false
            self.endBackgroundProcessing()
        }
    }

    /// Resume an interrupted agent loop. Injects a "Continue" user message
    /// into agentHistory so the model knows to pick up where it left off.
    func resume() {
        settlePendingStop(before: "resume")  // [T-stop-cleanup-before-new-turn]
        guard !isProcessing, canResume else { return }
        // [T-ios-orphan-user-tail GH#262/#263] A tail of "user turn with no
        // reply at all" has no assistant row to resume INTO — the reply never
        // reached the store, so loadSession rebuilt the transcript ending on
        // the user bubble. Take a separate path that asks for the reply from
        // scratch instead of bailing here, which is what left the session with
        // no recovery affordance whatsoever.
        guard let lastMsg = messages.last else { return }
        if lastMsg.role != .assistant {
            guard lastMsg.role == .user else { return }
            resumeUnansweredUserTurn()
            return
        }

        // [T-ios-retry-keyboard] Same origin as retry(): continuing an
        // interrupted turn is not a fresh send.
        turnStartedByRetry = true

        canResume = false
        userDidCancel = false
        delegationResultsMuted = false

        // Safety: trim any uncommitted blocks (should be no-op with new cancel flow).
        // [T-ios-retry-wipes-prior-text] Same fix as retry(): the blind
        // removeSubrange(committedBlockCount...) here wiped committed post-tool text
        // when committedBlockCount lagged (the warning below literally predicted it).
        // clearUncommittedStreamTail preserves non-empty text + terminal tools while
        // still dropping the uncommitted partial/streaming tail.
        if committedBlockCount < lastMsg.blocks.count {
            logger.info("⏹️[StopDiag] resume() pre-trim committed=\(self.committedBlockCount) blocks=\(lastMsg.blocks.count) — preserving committed text/tools via clearUncommittedStreamTail")
            Self.clearUncommittedStreamTail(lastMsg, committedBlockCount: committedBlockCount)
        } else {
            logger.info("⏹️[StopDiag] resume() no trim (committed=\(self.committedBlockCount) >= blocks=\(lastMsg.blocks.count))")
        }

        // Mark any remaining tool blocks with nil status as cancelled
        for block in lastMsg.blocks {
            if block.toolStatus == nil, block.kind != .text {
                block.toolStatus = .cancelled
            }
        }

        // Inject a "Continue" user message only when history ends with assistant
        // (Case 2a: text streaming cancel). For Case 1 (tool cancel), history already
        // ends with tool_result (user role) and is valid for the next API call.
        if agentHistory.last?.role == .assistant {
            let continueMsg = AgentMessage(role: .user, parts: [
                .text("<system-reminder>The user stopped the previous response but now wants to continue. Pick up exactly where you left off.</system-reminder>")
            ])
            let continueIdx = agentHistory.count
            agentHistory.append(continueMsg)
            Task { @MainActor [weak self] in
                guard let self else { return }
                if let pid = await self.persistAgentMessage(continueMsg), continueIdx < self.agentHistory.count {
                    self.agentHistory[continueIdx].dbMessageId = pid
                }
            }
        }

        // [T-ios-stale-error-banner] Was a bare `errorMessage = nil`, which cleared
        // only the transient top banner. The row-attached error cards (and their
        // persisted error_info) stayed in the transcript while the continued turn
        // streamed underneath them. Runs BEFORE the index is captured: the sweep
        // can remove empty carrier rows, which would shift `messages.count`.
        clearSupersededErrors(reason: "resume", keeping: lastMsg)
        let existingMsgIdx = messages.count - 1
        let existingBlockCount = lastMsg.blocks.count
        isProcessing = true

        ensureKernelBooted()
        beginBackgroundProcessing()

        currentTask = Task { [weak self] in
            guard let self else { return }

            while self.kernelStatus == .booting {
                try? await Task.sleep(nanoseconds: 100_000_000)
            }
            if case .failed(let msg) = self.kernelStatus {
                self.errorMessage = "Kernel not available: \(msg)"
                self.isProcessing = false
                self.endBackgroundProcessing()
                return
            }

            let resumeSid = self.sessionId ?? "unknown"
            guard let slotLease = await self.acquireSessionSlot(resumeSid) else { return }
            defer { SessionConcurrencyManager.shared.release(slotLease) }

            do {
                try await self.runTurnLoop(resumingAt: existingMsgIdx, committedBlocks: existingBlockCount)
            } catch is CancellationError {
                logger.info("Agent loop cancelled (resume)")
                self.finishStoppedTurn()
            } catch {
                let rawDesc = String(describing: error)
                logger.warning("Agent loop error (resume): \(rawDesc)")
                if let llmErr = error as? LLMError {
                    logger.warning("Agent loop LLMError detail: \(llmErr.errorDescription ?? "nil")")
                }
                if self.turnWasStopped {   // [T-stop-queued-cancel-error]
                    self.finishStoppedTurn()
                } else {
                    let displayDesc = Self.friendlyErrorMessage((error as? LocalizedError)?.errorDescription ?? rawDesc)
                    // [T-ios-retry-tool-blocks-invisible / T-stream-empty-banner-trace]
                    // Resolve the streaming assistant by the last ASSISTANT row,
                    // not messages.last. A queued .user message (enqueuePrompt
                    // appends one mid-tool) sits AFTER the candidate, so
                    // messages.last would be that user row — the error then fell
                    // through to the top red banner (vm.errorMessage) instead of
                    // attaching to the assistant bubble. Same root cause as the
                    // Stop-loses-content fix.
                    if let last = self.messages.last(where: { $0.role == .assistant }) {
                        last.error = displayDesc
                        Task { await self.persistErrorInfo(displayDesc) }  // [T-error-persist-ios]
                        last.blocks.removeAll { $0.kind == .text && $0.content.isEmpty }
                        for block in last.blocks {
                            if case .streaming = block.toolStatus { block.toolStatus = .cancelled }
                            else if case .running = block.toolStatus { block.toolStatus = .cancelled }
                        }
                    } else {
                        self.reportTurnFailure(displayDesc)   // [T-ios-error-banner-lost]
                    }
                }
            }
            if self.userDidCancel { self.handleUserCancelledCleanup() }
            // [T-stop-with-queue-render-desync] See send(): Stop's cancel() owns
            // state teardown; a superseded task must not drain or flip isProcessing.
            guard !Task.isCancelled else {
                logger.info("🔄SESSION [vm=\(self.vmInstanceId)] resume epilogue skipped (task cancelled) session=\(self.sessionId ?? "nil")")
                return
            }
            await self.drainQueuedPrompts()
            // Same baseline refresh as send()'s epilogue. Without it the rows the
            // resumed loop wrote looked like another writer's: the next reload
            // rebuilt the whole chat (FD704863, 12:45:55 "LOAD branch=
            // hasRemovedMessages knownCount=2050 dbCount=2048").
            await self.refreshDbBaselineFromStore()
            logger.info("🔄SESSION [vm=\(self.vmInstanceId)] resume DONE session=\(self.sessionId ?? "nil")")
            self.playCompletionHaptic()
            self.isProcessing = false
            self.endBackgroundProcessing()
        }
    }

    /// [T-ios-orphan-user-tail GH#262/#263] Ask for the reply to a user turn
    /// that never got one.
    ///
    /// Reached only from `resume()`, and only for the tail shape described in
    /// `recheckCanResumeFromHistory` — the user message was persisted, then the
    /// process died (backgrounded app reclaimed by iOS) before any assistant
    /// content reached the store. There is no partial reply to continue, so
    /// this deliberately does NOT reuse resume()'s machinery:
    ///
    ///   * no `<system-reminder>` "the user stopped the previous response" turn
    ///     is injected. That text describes a USER cancelling mid-reply; here
    ///     the reply never began, and telling the model otherwise would make it
    ///     apologise for or "pick up" something that does not exist. It is also
    ///     unnecessary — agentHistory already ends with a user turn, which is
    ///     exactly the shape the API expects.
    ///   * `resumingAt` is nil, so runAgentLoop appends a FRESH assistant row
    ///     rather than resuming into one (there is none to resume into).
    ///
    /// The result is that Resume on this session means "answer my last
    /// message", which is what the user is actually asking for.
    ///
    /// [T-user-ask-notsent-retry] `afterHiddenNudge`: the turn to answer is a
    /// hidden user row the caller just appended to agentHistory (the user_ask
    /// Retry), so the visible transcript ends on the assistant instead.
    func resumeUnansweredUserTurn(afterHiddenNudge: Bool = false) {
        settlePendingStop(before: "resumeUnansweredUserTurn")  // [T-stop-cleanup-before-new-turn]
        if !afterHiddenNudge {
            guard let lastUser = messages.last, lastUser.role == .user else { return }
        }
        logger.info("[OrphanTail] resume on unanswered user turn — requesting a fresh reply session=\(self.sessionId ?? "nil") history=\(self.agentHistory.count)")

        // Same origin marker as retry()/resume(): this turn was started by the
        // user re-running an old message, so the auto-focus observer must not
        // treat its completion as "a reply arrived". [T-ios-retry-keyboard]
        turnStartedByRetry = true

        canResume = false
        userDidCancel = false
        delegationResultsMuted = false
        errorMessage = nil
        // Nothing partial to preserve, so the resume()/retry() block-trimming
        // has no counterpart here: the new reply starts from an empty row.
        committedBlockCount = 0
        isProcessing = true
        isNearBottom = true
        forceScrollToBottom.send()

        ensureKernelBooted()
        beginBackgroundProcessing()

        currentTask = Task { [weak self] in
            guard let self else { return }

            while self.kernelStatus == .booting {
                try? await Task.sleep(nanoseconds: 100_000_000)
            }
            if case .failed(let msg) = self.kernelStatus {
                self.errorMessage = "Kernel not available: \(msg)"
                self.isProcessing = false
                self.endBackgroundProcessing()
                return
            }

            let sid = self.sessionId ?? "unknown"
            guard let slotLease = await self.acquireSessionSlot(sid) else { return }
            defer { SessionConcurrencyManager.shared.release(slotLease) }

            do {
                try await self.runTurnLoop()
            } catch is CancellationError {
                logger.info("Agent loop cancelled (orphan-tail resume)")
                self.finishStoppedTurn()
            } catch {
                let rawDesc = String(describing: error)
                logger.warning("Agent loop error (orphan-tail resume): \(rawDesc)")
                if self.turnWasStopped {   // [T-stop-queued-cancel-error]
                    self.finishStoppedTurn()
                } else {
                    let displayDesc = Self.friendlyErrorMessage((error as? LocalizedError)?.errorDescription ?? rawDesc)
                    // runAgentLoop appended the assistant row, so this attaches
                    // to the bubble; reportTurnFailure is the fallback for the
                    // window before that append. [T-ios-error-banner-lost]
                    if let last = self.messages.last(where: { $0.role == .assistant }) {
                        last.error = displayDesc
                        Task { await self.persistErrorInfo(displayDesc) }  // [T-error-persist-ios]
                        last.blocks.removeAll { $0.kind == .text && $0.content.isEmpty }
                    } else {
                        self.reportTurnFailure(displayDesc)
                    }
                }
            }
            if self.userDidCancel { self.handleUserCancelledCleanup() }
            guard !Task.isCancelled else {
                logger.info("🔄SESSION [vm=\(self.vmInstanceId)] orphan-tail resume epilogue skipped (task cancelled) session=\(self.sessionId ?? "nil")")
                return
            }
            await self.drainQueuedPrompts()
            logger.info("🔄SESSION [vm=\(self.vmInstanceId)] orphan-tail resume DONE session=\(self.sessionId ?? "nil")")
            self.playCompletionHaptic()
            self.isProcessing = false
            self.endBackgroundProcessing()
        }
    }

    /// Retry from a specific user message: roll back UI and history to the state
    /// just after that user message was sent, then re-run the agent loop.
    /// [T-ios-retry-anchor-synthetic-user] True when this agentHistory entry
    /// corresponds to a user bubble in `messages`. The agent loop also appends
    /// user-role entries that have NO bubble: pure tool_result carriers, the
    /// resume() stop-continue `<system-reminder>` message (see resume()), and
    /// the browser-takeover note (text + screenshot, AIChatViewModel+
    /// BackgroundTask.waitIfBrowserTakeover). Counting those against the UI
    /// bubble ordinal made retry/edit truncation anchor one user message too
    /// early — silently dropping the retried message plus the whole last turn,
    /// so the model "re-answered" the previous instruction instead.
    /// A user entry counts as a bubble iff it carries user-visible payload:
    /// a non-synthetic text part, or a non-tool payload (image/attachment)
    /// not accompanied by synthetic text.
    static func isUserBubbleEntry(_ entry: AgentMessage) -> Bool {
        guard entry.role == .user else { return false }
        var hasVisibleText = false
        var hasSyntheticText = false
        var hasNonToolPayload = false
        for part in entry.parts {
            switch part {
            case .text(let t):
                let trimmed = t.trimmingCharacters(in: .whitespacesAndNewlines)
                if trimmed.isEmpty { continue }
                if trimmed.hasPrefix("<system-reminder>") || trimmed.hasPrefix("[Browser takeover]") {
                    hasSyntheticText = true
                } else {
                    hasVisibleText = true
                }
            case .imageData:
                hasNonToolPayload = true
            case .toolUse, .toolResult:
                continue
            }
        }
        return hasVisibleText || (hasNonToolPayload && !hasSyntheticText)
    }
}

// MARK: - One attached image -> what the model is sent [T-image-real-seams]

// BEGIN InlineAttachmentImage
/// Which user-attachment path an image is inlined on. The two paths differ
/// today and this extraction keeps them different: `.send` (send()) runs the
/// compressor ladder and labels any re-encoded output JPEG; `.queue`
/// (processAttachments, prompts queued while the agent is busy) has no ladder
/// and keeps a GIF / WebP label on resized JPEG bytes. Both differences are
/// tracked as known gaps; this is the shared seam, not the fix.
enum AttachmentInlineRoute {
    case send
    case queue
}

/// The bytes and MIME type an attached image is inlined with.
struct AttachmentInlineImage {
    /// After the 2000 px long-edge resize, or the original bytes when the
    /// image was already within it (or could not be decoded).
    let resized: Data
    /// What goes to the model: the compressor ladder's output on `.send`,
    /// `resized` on `.queue`.
    let final: Data
    let mimeType: String
}

extension AIChatViewModel {
    /// Resize, (send route only) compress under the per-image budget, and pick
    /// the MIME type for one attached image. `ext` is the attachment file's
    /// lowercased path extension. Shared by send() and processAttachments
    /// (AIChatViewModel+Attachments.swift).
    static func inlineAttachmentImage(_ data: Data, ext: String, route: AttachmentInlineRoute) -> AttachmentInlineImage {
        let resized = Self.resizedImageData(data, maxLongEdge: 2000) ?? data
        switch route {
        case .send:
            // [T-image-budget-base64] The ladder measures its output
            // in RAW bytes, so hand it the raw equivalent of the
            // per-image base64 budget; every comparison below is
            // then done in base64 bytes, the unit the budgets are in.
            let perImageRawTarget = Self.rawBytesForBase64Budget(Self.kPerImageMaxBytes)
            let compressed = Self.compressedImageDataUnderBudget(resized, targetMaxBytes: perImageRawTarget).data
            let mime: String
            if compressed.count != data.count {
                // We re-encoded (resize or compressor ladder
                // ran). Output is always JPEG.
                mime = "image/jpeg"
            } else {
                switch ext {
                case "png":  mime = "image/png"
                case "gif":  mime = "image/gif"
                case "webp": mime = "image/webp"
                default:     mime = "image/jpeg"
                }
            }
            return AttachmentInlineImage(resized: resized, final: compressed, mimeType: mime)
        case .queue:
            let mime: String
            switch ext {
            case "png": mime = resized.count == data.count ? "image/png" : "image/jpeg"
            case "gif": mime = "image/gif"
            case "webp": mime = "image/webp"
            default: mime = "image/jpeg"
            }
            return AttachmentInlineImage(resized: resized, final: resized, mimeType: mime)
        }
    }

    /// Send route's per-message budget, in base64 bytes: would inlining an
    /// image of `compressedB64` push the message past `kMessageImageMaxBytes`?
    static func attachmentImageOverflowsMessage(cumulativeImageBytes: Int, compressedB64: Int) -> Bool {
        (cumulativeImageBytes + compressedB64) > Self.kMessageImageMaxBytes
    }
}
// END InlineAttachmentImage

extension AIChatViewModel {
    /// [T-limits-per-parent] The concurrency gate every agent-loop entry
    /// (send / retry / resume / retry-from-message) passes before running.
    ///
    /// A sub agent run (`helperConfig != nil`: a delegate_task child or a
    /// scheduled child-of-current) is exempt - it never takes one of the
    /// session slots and never waits; its own per-parent cap is enforced by
    /// AgentJobRegistry before it starts. Everyone else waits for a slot.
    ///
    /// Returns the lease to hand back with `SessionConcurrencyManager.release`
    /// (callers `defer` it right after), or nil when the wait was cancelled -
    /// the run state has then been reset and the caller must return. A nil
    /// result holds nothing, so there is nothing to release.
    func acquireSessionSlot(_ sid: String) async -> SessionSlotLease? {
        let concurrency = SessionConcurrencyManager.shared
        let exempt = helperConfig != nil
        self.isSuspended = !exempt && concurrency.runningSessions.count >= concurrency.maxConcurrent
        do {
            let lease = try await concurrency.acquire(sessionId: sid, exempt: exempt)
            self.isSuspended = false
            return lease
        } catch {
            self.isSuspended = false
            self.isProcessing = false
            self.endBackgroundProcessing()
            return nil
        }
    }
}

// MARK: - [SendPerf] send-path timing [PERF-261020-03]

/// Step timings of one send, from the composer's `performSend` (or `send()`
/// for a programmatic turn) to the first frame that shows the user bubble.
/// Release builds keep it: the reports come from TestFlight/App Store users.
///
/// Log lines (category SendPerf), never any message text:
///  - `[SendPerf] step=<name> ms=<since previous step> at=<since begin> ...`
///    for each synchronous step on the main thread. A step's `ms` covers
///    everything since the previous step, so the steps add up to `sync`.
///  - `[SendPerf] detail=<name> ms=...` for sub-timings inside a step
///    (replanTrim, checkContextBeforeSend); they do not move the step clock.
///  - `[SendPerf] firstCommitAfterSync at=...`: the first Core Animation
///    commit after the synchronous path ends (SwiftUI re-rendering the
///    composer / isProcessing state); same observer ordering as firstFrame.
///  - `[SendPerf] snapshotApplied at=...`: the message list applied the
///    diffable snapshot that holds the new user bubble (main queue, after the
///    `$messages` publisher hop).
///  - `[SendPerf] firstFrame at=...`: the first Core Animation commit after
///    that apply - a one-shot run-loop observer on `beforeWaiting`, ordered
///    just after CA's own commit observer (2_000_000). This is when the layer
///    tree with the bubble's cell is handed to the render server; the pixels
///    reach the glass on the next vsync, about one frame later.
///  - `[SendPerf] total sync=.. firstFrame=.. ...` once both are known (or
///    the frame did not come within 3 s: firstFrame=-1).
///
/// Cost: a few CFAbsoluteTimeGetCurrent() calls and ~25 log lines per send.
@MainActor
enum SendPerf {
    private static let log = AppLogger(category: "SendPerf")
    private enum Phase { case idle, sync, awaitingFrame }

    private static var phase = Phase.idle
    private static var generation = 0
    private static var origin = ""
    private static var outcome = "sent"
    private static var startedAt: CFAbsoluteTime = 0
    private static var lastAt: CFAbsoluteTime = 0
    private static var syncMs: Double?
    private static var applyMs: Double?
    private static var frameMs: Double?
    private static var firstCommitMs: Double?
    private static var pendingMessageId: UUID?
    private static var msgs = -1
    private static var agentHistory = -1
    private static var effectiveEntries = -1
    private static var historyTokens = -1
    private static var replanned = false

    /// True between `begin` and the end of the synchronous send path.
    static var inSync: Bool { phase == .sync }

    nonisolated static func now() -> CFAbsoluteTime { CFAbsoluteTimeGetCurrent() }
    nonisolated static func ms(_ seconds: CFAbsoluteTime) -> String { String(format: "%.1f", seconds * 1000) }

    static func begin(origin: String) {
        if phase != .idle { log.info("[SendPerf] previous send (gen=\(generation)) superseded before total") }
        generation &+= 1
        phase = .sync
        self.origin = origin
        outcome = "sent"
        startedAt = now()
        lastAt = startedAt
        syncMs = nil; applyMs = nil; frameMs = nil; firstCommitMs = nil
        pendingMessageId = nil
        msgs = -1; agentHistory = -1; effectiveEntries = -1; historyTokens = -1
        replanned = false
        log.info("[SendPerf] step=begin gen=\(generation) origin=\(origin)")
    }

    /// `send()` called without the composer (programmatic turn): it opens its
    /// own measurement. Returns whether the caller owns it and must end it.
    static func beginIfIdle(origin: String) -> Bool {
        guard phase != .sync else { return false }
        begin(origin: origin)
        return true
    }

    /// Ends the previous step and logs its duration.
    static func step(_ name: String, _ extra: @autoclosure () -> String = "") {
        guard phase == .sync else { return }
        let t = now()
        let e = extra()
        log.info("[SendPerf] step=\(name) ms=\(ms(t - lastAt)) at=\(ms(t - startedAt))\(e.isEmpty ? "" : " " + e)")
        lastAt = t
    }

    /// A sub-timing inside the current step; does not move the step clock.
    static func detail(_ name: String, since start: CFAbsoluteTime, _ extra: @autoclosure () -> String = "") {
        guard phase == .sync else { return }
        let e = extra()
        log.info("[SendPerf] detail=\(name) ms=\(ms(now() - start))\(e.isEmpty ? "" : " " + e)")
    }

    static func noteHistory(effectiveEntries: Int, tokens: Int) {
        guard phase == .sync else { return }
        self.effectiveEntries = effectiveEntries
        historyTokens = tokens
    }

    static func noteReplanned() { if phase == .sync { replanned = true } }

    static func noteUserMessage(_ id: UUID, msgs: Int, agentHistory: Int) {
        guard phase == .sync else { return }
        pendingMessageId = id
        self.msgs = msgs
        self.agentHistory = agentHistory
    }

    /// The send stopped before a bubble was added (compaction prompt, guard).
    static func setOutcome(_ value: String) { if phase == .sync { outcome = value } }

    static func endSync() {
        guard phase == .sync else { return }
        syncMs = (now() - startedAt) * 1000
        phase = .awaitingFrame
        // The first Core Animation commit after the synchronous path: what
        // SwiftUI re-renders for the state send() changed (composer cleared,
        // isProcessing) before the list's main-queue snapshot apply runs.
        let commitGen = generation
        let start = startedAt
        let commitObserver = CFRunLoopObserverCreateWithHandler(nil, CFRunLoopActivity.beforeWaiting.rawValue, false, 2_000_001) { _, _ in
            MainActor.assumeIsolated {
                guard generation == commitGen else { return }
                firstCommitMs = (now() - start) * 1000
                log.info("[SendPerf] firstCommitAfterSync at=\(String(format: "%.1f", firstCommitMs ?? -1))")
            }
        }
        CFRunLoopAddObserver(CFRunLoopGetMain(), commitObserver, .commonModes)
        guard pendingMessageId != nil, frameMs == nil else { emitTotal(); return }
        let gen = generation
        DispatchQueue.main.asyncAfter(deadline: .now() + 3) {
            guard generation == gen, phase == .awaitingFrame else { return }
            emitTotal()
        }
    }

    /// Called by the message list right after a structural snapshot apply.
    /// `visible` tells whether the bubble's cell is on screen at commit time.
    static func snapshotApplied(messages: [ChatMessage], visible: @escaping () -> Bool) {
        guard phase != .idle, applyMs == nil, let id = pendingMessageId,
              messages.suffix(4).contains(where: { $0.id == id }) else { return }
        let t = now()
        applyMs = (t - startedAt) * 1000
        log.info("[SendPerf] snapshotApplied at=\(ms(t - startedAt)) msgs=\(messages.count)")
        let gen = generation
        // Order 2_000_001: right after Core Animation's commit observer.
        let observer = CFRunLoopObserverCreateWithHandler(nil, CFRunLoopActivity.beforeWaiting.rawValue, false, 2_000_001) { _, _ in
            MainActor.assumeIsolated {
                guard generation == gen, phase != .idle, frameMs == nil else { return }
                let f = now()
                frameMs = (f - startedAt) * 1000
                log.info("[SendPerf] firstFrame at=\(ms(f - startedAt)) sinceApply=\(ms(f - t)) cellVisible=\(visible())")
                if phase == .awaitingFrame { emitTotal() }
            }
        }
        CFRunLoopAddObserver(CFRunLoopGetMain(), observer, .commonModes)
    }

    private static func emitTotal() {
        let f = frameMs.map { String(format: "%.1f", $0) } ?? "-1"
        let a = applyMs.map { String(format: "%.1f", $0) } ?? "-1"
        let s = syncMs.map { String(format: "%.1f", $0) } ?? "-1"
        let c = firstCommitMs.map { String(format: "%.1f", $0) } ?? "-1"
        log.info("[SendPerf] total sync=\(s)ms firstFrame=\(f)ms firstCommit=\(c)ms snapshotApplied=\(a)ms msgs=\(msgs) agentHistory=\(agentHistory) effectiveEntries=\(effectiveEntries) historyTokens=\(historyTokens) replanned=\(replanned) origin=\(origin) outcome=\(outcome) gen=\(generation)")
        phase = .idle
        pendingMessageId = nil
    }
}

// ===== from DshKit/JSON.swift =====

/// Minimal lossless DshJSON value. Deliberately boring: the wire is DshJSON, the UI is Swift,
/// and everything in between goes through this type.
public enum DshJSON: Sendable, Equatable {
    case null
    case bool(Bool)
    case number(Double)
    case string(String)
    case array([DshJSON])
    case object([String: DshJSON])
}

// MARK: - Literals

extension DshJSON: ExpressibleByNilLiteral {
    public init(nilLiteral: ()) { self = .null }
}

extension DshJSON: ExpressibleByBooleanLiteral {
    public init(booleanLiteral value: Bool) { self = .bool(value) }
}

extension DshJSON: ExpressibleByIntegerLiteral {
    public init(integerLiteral value: Int) { self = .number(Double(value)) }
}

extension DshJSON: ExpressibleByFloatLiteral {
    public init(floatLiteral value: Double) { self = .number(value) }
}

extension DshJSON: ExpressibleByStringLiteral {
    public init(stringLiteral value: String) { self = .string(value) }
}

extension DshJSON: ExpressibleByArrayLiteral {
    public init(arrayLiteral elements: DshJSON...) { self = .array(elements) }
}

extension DshJSON: ExpressibleByDictionaryLiteral {
    public init(dictionaryLiteral elements: (String, DshJSON)...) {
        self = .object(Dictionary(elements, uniquingKeysWith: { _, last in last }))
    }
}

// MARK: - Access

public extension DshJSON {
    subscript(key: String) -> DshJSON {
        if case let .object(object) = self { return object[key] ?? .null }
        return .null
    }

    subscript(path: String...) -> DshJSON {
        path.reduce(self) { $0[$1] }
    }

    var isNull: Bool { if case .null = self { true } else { false } }

    var bool: Bool? { if case let .bool(value) = self { value } else { nil } }
    var int: Int? {
        switch self {
        case let .number(value): return Int(value)
        case let .string(text): return Int(text)
        default: return nil
        }
    }
    var double: Double? {
        switch self {
        case let .number(value): return value
        case let .string(text): return Double(text)
        default: return nil
        }
    }
    var string: String? { if case let .string(value) = self { value } else { nil } }
    var array: [DshJSON] { if case let .array(value) = self { value } else { [] } }
    var object: [String: DshJSON]? { if case let .object(value) = self { value } else { nil } }

    /// Decode a DshJSON string that itself holds DshJSON (tool-call arguments arrive this way).
    var embeddedJSON: DshJSON? {
        guard let text = string, let data = text.data(using: .utf8) else { return nil }
        return try? DshJSON.parse(data)
    }
}

// MARK: - Codec

public extension DshJSON {
    static func parse(_ data: Data) throws -> DshJSON {
        let any = try JSONSerialization.jsonObject(with: data, options: [.fragmentsAllowed])
        return DshJSON(any)
    }

    init(_ any: Any) {
        switch any {
        case is NSNull:
            self = .null
        case let value as NSNumber:
            // `as? Bool` succeeds for NSNumber(0)/NSNumber(1) on Darwin and Linux alike,
            // so a numeric 0/1 would silently become false/true. CFBoolean is the only
            // NSNumber whose objC type is 'c'/'B'; DshJSON integers are 'i'/'q'/'d'.
            let objcType = String(cString: value.objCType)
            self = (objcType == "c" || objcType == "B")
                ? .bool(value.boolValue)
                : .number(value.doubleValue)
        case let value as String:
            self = .string(value)
        case let value as DshJSON:
            self = value
        case let value as [Any]:
            self = .array(value.map(DshJSON.init))
        case let value as [String: Any]:
            self = .object(value.mapValues(DshJSON.init))
        default:
            self = .null
        }
    }

    var foundationValue: Any {
        switch self {
        case .null: return NSNull()
        case let .bool(value): return value
        case let .number(value): return value
        case let .string(value): return value
        case let .array(value): return value.map(\.foundationValue)
        case let .object(value): return value.mapValues(\.foundationValue)
        }
    }

    func encode() throws -> Data {
        try JSONSerialization.data(withJSONObject: foundationValue, options: [.fragmentsAllowed])
    }

    func encodedString() -> String {
        (try? encode()).map { String(decoding: $0, as: UTF8.self) } ?? ""
    }
}

// MARK: - Convenience

public extension DshJSON {
    /// Merge one string-valued field into an object (used to assemble requests).
    func setting(_ key: String, _ value: DshJSON) -> DshJSON {
        var fields = object ?? [:]
        fields[key] = value
        return .object(fields)
    }

    /// Pretty print a tool-call argument blob for display; falls back to the raw string.
    var prettyPrinted: String {
        guard let text = string else { return encodedString() }
        guard let data = text.data(using: .utf8), let parsed = try? DshJSON.parse(data) else { return text }
        return prettyPrint(parsed, indent: 0)
    }

    private func prettyPrint(_ value: DshJSON, indent: Int) -> String {
        let pad = String(repeating: "  ", count: indent)
        let inner = String(repeating: "  ", count: indent + 1)
        switch value {
        case .null, .bool, .number, .string:
            return scalarText(value)
        case let .array(items):
            guard !items.isEmpty else { return "[]" }
            let body = items.map { inner + prettyPrint($0, indent: indent + 1) }.joined(separator: ",\n")
            return "[\n" + body + "\n" + pad + "]"
        case let .object(fields):
            guard !fields.isEmpty else { return "{}" }
            let body = fields.keys.sorted().map { key in
                inner + "\"" + key + "\": " + prettyPrint(fields[key]!, indent: indent + 1)
            }.joined(separator: ",\n")
            return "{\n" + body + "\n" + pad + "}"
        }
    }

    private func scalarText(_ value: DshJSON) -> String {
        switch value {
        case .null: return "null"
        case let .bool(v): return v ? "true" : "false"
        case let .number(v): return v == v.rounded() ? String(Int(v)) : String(v)
        case let .string(v): return v
        default: return ""
        }
    }
}


// ===== from DshKit/EngineClient.swift =====

/// Error reported by the engine for one RPC, or by the transport itself.
public struct DshEngineError: LocalizedError, Sendable {
    public let code: String?
    public let message: String
    public let detail: DshJSON

    public init(code: String?, message: String, detail: DshJSON = .null) {
        self.code = code
        self.message = message
        self.detail = detail
    }

    public var errorDescription: String? { message }
}

/// The engine's HTTP API, spoken exactly the way its own web frontend speaks it:
/// the launch token is exchanged for a session cookie, then every call is
/// `POST /api/<method>` carrying a `client-request` envelope.
///
/// Shape and behaviour follow fish-pocket's `Core/DshEngineClient.swift` (MIT).
public final class DshEngineClient: NSObject, @unchecked Sendable, URLSessionTaskDelegate {
    public let origin: URL
    public private(set) var cookieHeader: String?

    private var session: URLSession!
    private let lock = NSLock()

    /// - Parameter origin: e.g. `http://192.168.1.10:9923` — no path, no query.
    public init(origin: URL) {
        self.origin = origin
        super.init()
        let configuration = URLSessionConfiguration.ephemeral
        configuration.httpShouldSetCookies = false
        configuration.httpCookieAcceptPolicy = .never
        configuration.timeoutIntervalForRequest = 600
        configuration.waitsForConnectivity = true
        session = URLSession(configuration: configuration, delegate: self, delegateQueue: nil)
    }

    /// GET `/?token=…` answers 303 with `Set-Cookie`; read the cookie instead of following it.
    public func authenticate(token: String?) async throws {
        guard let token, !token.isEmpty else { return }   // hosts on loopback may not require one
        guard var components = URLComponents(url: origin, resolvingAgainstBaseURL: false) else {
            throw DshEngineError(code: "AUTH", message: "主机地址无效")
        }
        components.queryItems = [URLQueryItem(name: "token", value: token)]
        guard let url = components.url else { throw DshEngineError(code: "AUTH", message: "令牌无法编码") }

        let (_, response) = try await session.data(for: URLRequest(url: url))
        guard let http = response as? HTTPURLResponse,
              let setCookie = http.value(forHTTPHeaderField: "Set-Cookie"),
              let pair = setCookie.split(separator: ";").first
        else {
            throw DshEngineError(code: "AUTH", message: "引擎拒绝了登录令牌（HTTP \((response as? HTTPURLResponse)?.statusCode ?? 0)）")
        }
        lock.lock()
        cookieHeader = String(pair).trimmingCharacters(in: .whitespaces)
        lock.unlock()
    }

    /// A request carrying the session cookie.
    public func request(_ url: URL) -> URLRequest {
        var request = URLRequest(url: url)
        lock.lock()
        let cookie = cookieHeader
        lock.unlock()
        if let cookie { request.setValue(cookie, forHTTPHeaderField: "Cookie") }
        return request
    }

    /// One RPC call; returns `result.value`, throws `result.error`.
    @discardableResult
    public func call(_ method: String, _ args: DshJSON = .object([:])) async throws -> DshJSON {
        var request = self.request(origin.appendingPathComponent("api/\(method)"))
        request.httpMethod = "POST"
        request.setValue("application/json", forHTTPHeaderField: "content-type")
        let envelope: DshJSON = [
            "type": "client-request",
            "rpcId": .string(UUID().uuidString.lowercased()),
            "method": .string(method),
            "payload": ["args": args],
        ]
        request.httpBody = try envelope.encode()

        let (data, response) = try await session.data(for: request)
        let status = (response as? HTTPURLResponse)?.statusCode ?? 0
        guard let reply = try? DshJSON.parse(data) else {
            throw DshEngineError(code: "HTTP_\(status)", message: "\(method) 返回了无法解析的响应（HTTP \(status)）")
        }
        let result = reply["result"]
        if result["ok"].bool == true { return result["value"] }
        let error = result["error"].isNull ? reply["error"] : result["error"]
        throw DshEngineError(
            code: error["code"].string,
            message: error["message"].string ?? "\(method) 调用失败（HTTP \(status)）",
            detail: error
        )
    }

    /// Do not follow the 303: following it would consume the Set-Cookie we need.
    public func urlSession(
        _ session: URLSession,
        task: URLSessionTask,
        willPerformHTTPRedirection response: HTTPURLResponse,
        newRequest request: URLRequest,
        completionHandler: @escaping (URLRequest?) -> Void
    ) {
        completionHandler(nil)
    }
}


// ===== from DshKit/StreamMux.swift =====

/// Every streaming endpoint (`session/follow`, `session/control`, `workspace/follow`, …)
/// shares one WebSocket at `/api/remote.mux`. Each logical stream is opened with
/// `{type:"open", streamId, endpoint, payload:{args}}`; the engine answers with `item`
/// frames and finishes with `end` or `error`; the client may `cancel`.
///
/// Shape and behaviour follow fish-pocket's `Core/DshStreamMux.swift` (MIT).
public final class DshStreamMux: NSObject, @unchecked Sendable, URLSessionWebSocketDelegate {
    private struct State {
        var task: URLSessionWebSocketTask?
        var opened = false
        var waiters: [CheckedContinuation<Void, Error>] = []
        var streams: [String: AsyncThrowingStream<DshJSON, Error>.Continuation] = [:]
    }

    private let client: DshEngineClient
    private let lock = NSLock()
    private var state = State()

    public init(client: DshEngineClient) {
        self.client = client
        super.init()
    }

    /// Open one logical stream. The sequence ends on the engine's `end`, throws its `error`,
    /// and cancels the engine-side stream when the consumer stops iterating.
    public func open(_ endpoint: String, _ args: DshJSON) -> AsyncThrowingStream<DshJSON, Error> {
        openDuplex(endpoint, args).items
    }

    /// A stream that also carries the client's items up (terminal input, for example):
    /// `send` delivers one `item` frame on the same logical stream.
    public func openDuplex(
        _ endpoint: String,
        _ args: DshJSON
    ) -> (items: AsyncThrowingStream<DshJSON, Error>, send: @Sendable (DshJSON) async throws -> Void) {
        let streamId = UUID().uuidString.lowercased()

        let items = AsyncThrowingStream<DshJSON, Error> { continuation in
            lock.lock(); state.streams[streamId] = continuation; lock.unlock()

            continuation.onTermination = { [weak self] reason in
                guard let self else { return }
                self.lock.lock()
                let wasOpen = self.state.streams.removeValue(forKey: streamId) != nil
                self.lock.unlock()
                if case .cancelled = reason, wasOpen {
                    Task { try? await self.send(["type": "cancel", "streamId": .string(streamId)]) }
                }
            }

            Task {
                do {
                    try await self.send([
                        "type": "open",
                        "streamId": .string(streamId),
                        "endpoint": .string(endpoint),
                        "payload": ["args": args],
                    ])
                } catch {
                    self.finish(streamId, error)
                }
            }
        }

        let send: @Sendable (DshJSON) async throws -> Void = { [weak self] value in
            try await self?.send(["type": "item", "streamId": .string(streamId), "value": value])
        }
        return (items, send)
    }

    // MARK: - Frames

    private func send(_ frame: DshJSON) async throws {
        let task = try await socket()
        let text = frame.encodedString()
        try await task.send(.string(text))
    }

    private func finish(_ streamId: String, _ error: Error?) {
        lock.lock()
        let continuation = state.streams.removeValue(forKey: streamId)
        lock.unlock()
        continuation?.finish(throwing: error)
    }

    private func socket() async throws -> URLSessionWebSocketTask {
        lock.lock()
        let existing = state.opened ? state.task : nil
        let needsCreate = state.task == nil
        lock.unlock()
        if let existing { return existing }

        if needsCreate {
            guard var components = URLComponents(url: client.origin, resolvingAgainstBaseURL: false) else {
                throw DshEngineError(code: "WS_URL", message: "主机地址无效")
            }
            components.scheme = components.scheme == "https" ? "wss" : "ws"
            components.path = "/api/remote.mux"
            let request = client.request(try components.url ?? client.origin)
            let session = URLSession(configuration: .default, delegate: self, delegateQueue: nil)
            let task = session.webSocketTask(with: request)
            task.maximumMessageSize = 64 * 1024 * 1024      // long snapshots are big
            lock.lock(); state.task = task; lock.unlock()
            task.resume()
            receive(on: task)
        }

        try await withCheckedThrowingContinuation { continuation in
            lock.lock()
            if state.opened {
                lock.unlock()
                continuation.resume()
            } else {
                state.waiters.append(continuation)
                lock.unlock()
            }
        }
        lock.lock()
        let task = state.task
        lock.unlock()
        guard let task else { throw DshEngineError(code: "WS_CLOSED", message: "连接已断开") }
        return task
    }

    private func receive(on task: URLSessionWebSocketTask) {
        task.receive { [weak self] result in
            guard let self else { return }
            switch result {
            case let .success(message):
                let data: Data
                switch message {
                case let .string(text): data = Data(text.utf8)
                case let .data(bytes): data = bytes
                @unknown default: data = Data()
                }
                if let frame = try? DshJSON.parse(data) { self.dispatch(frame) }
                self.receive(on: task)
            case let .failure(error):
                self.drop(task, error)
            }
        }
    }

    private func dispatch(_ frame: DshJSON) {
        guard let streamId = frame["streamId"].string else { return }
        switch frame["type"].string {
        case "item":
            lock.lock()
            let continuation = state.streams[streamId]
            lock.unlock()
            continuation?.yield(frame["value"])
        case "end":
            finish(streamId, nil)
        case "error":
            let error = frame["error"]
            finish(streamId, DshEngineError(
                code: error["code"].string,
                message: error["message"].string ?? "流读取失败",
                detail: error
            ))
        default:
            break
        }
    }

    /// The socket closed: end every stream on it; the next `open` reconnects.
    private func drop(_ task: URLSessionWebSocketTask, _ error: Error) {
        lock.lock()
        guard state.task === task else { lock.unlock(); return }
        state.task = nil
        state.opened = false
        let streams = Array(state.streams.values)
        state.streams.removeAll()
        let waiting = state.waiters
        state.waiters.removeAll()
        lock.unlock()

        streams.forEach { $0.finish(throwing: error) }
        waiting.forEach { $0.resume(throwing: error) }
    }

    public func urlSession(
        _ session: URLSession,
        webSocketTask: URLSessionWebSocketTask,
        didOpenWithProtocol protocol: String?
    ) {
        lock.lock()
        state.opened = true
        let waiting = state.waiters
        state.waiters.removeAll()
        lock.unlock()
        waiting.forEach { $0.resume() }
    }

    public func urlSession(
        _ session: URLSession,
        webSocketTask: URLSessionWebSocketTask,
        didCloseWith closeCode: URLSessionWebSocketTask.CloseCode,
        reason: Data?
    ) {
        drop(webSocketTask, DshEngineError(code: "WS_CLOSED", message: "连接已断开"))
    }
}


// ===== from DshKit/SessionEvent.swift =====

/// One committed Session log entry: what the host hands out as `{type:"event", event}`.
public struct DshSessionEvent: Sendable, Identifiable {
    public let type: String
    public let seq: Int
    public let time: Date
    public let data: DshJSON
    /// Canonical placement of a current-surface event. Anything but `append` rewrites history.
    public let surfaceOp: DshJSON

    public var id: Int { seq }
    /// Only append-origin events grow the conversation; replacements and pruning must be skipped.
    public var isAppend: Bool { surfaceOp.isNull || surfaceOp.string == "append" }

    public init(type: String, seq: Int, time: Date, data: DshJSON, surfaceOp: DshJSON = .null) {
        self.type = type
        self.seq = seq
        self.time = time
        self.data = data
        self.surfaceOp = surfaceOp
    }

    /// Decode one raw event object.
    public init?(_ json: DshJSON) {
        guard let type = json["type"].string else { return nil }
        self.type = type
        self.seq = json["seq"].int ?? 0
        self.time = Date(timeIntervalSince1970: (json["time"].double ?? 0) / 1000)
        self.data = json["data"]
        self.surfaceOp = json["surfaceOp"]
    }
}

/// The opening snapshot of `session/follow`.
public struct DshSessionSnapshot: Sendable {
    public let cursor: Int
    public let records: [DshSessionEvent]
    public let hasMore: Bool
    public let projections: DshJSON

    public init?( _ json: DshJSON) {
        guard json["type"].string == "snapshot" else { return nil }
        cursor = json["cursor"].int ?? 0
        hasMore = json["hasMore"].bool ?? false
        projections = json["projections"]
        records = json["records"].array.compactMap { DshSessionEvent($0["event"]) }
    }
}

/// One process-local assistant frame (`assistantStream: true`): token-level preview.
public struct DshAssistantFrame: Sendable {
    public enum Kind: Sendable { case start, chunk, end, unknown }
    public let kind: Kind
    public let attemptId: String
    public let revision: Int
    public let index: Int?
    /// Present on `chunk`: the provider's raw delta.
    public let chunk: DshJSON
    /// On `end`: `committed` (a durable `assistant/message` follows) or `abandoned`.
    public let outcome: String?

    public init?(_ json: DshJSON) {
        switch json["type"].string {
        case "start": kind = .start
        case "chunk": kind = .chunk
        case "end": kind = .end
        default: kind = .unknown
        }
        attemptId = json["attemptId"].string ?? ""
        revision = json["revision"].int ?? 0
        index = json["index"].int
        chunk = json["chunk"]
        outcome = json["outcome"]["kind"].string
    }

    /// Best-effort text of one delta. Provider deltas differ; an unknown shape is simply ignored.
    public var textDelta: String? {
        if let direct = chunk["text"].string ?? chunk["textDelta"].string { return direct }
        let delta = chunk["delta"]
        if !delta.isNull {
            if let text = delta.string { return text }
            if let text = delta["text"].string { return text }
        }
        let content = chunk["content"].array
        if !content.isEmpty {
            return content.compactMap { $0["text"].string }.joined()
        }
        return nil
    }

    public var isReasoning: Bool {
        let marker = (chunk["type"].string ?? "") + (chunk["delta"]["type"].string ?? "")
        return marker.contains("reasoning") || marker.contains("thinking")
    }
}

/// One item pulled off `session/follow`.
public enum DshFollowFrame: Sendable {
    case snapshot(DshSessionSnapshot)
    case event(DshSessionEvent)
    case assistant(DshAssistantFrame)
    case unknown(DshJSON)

    public init(_ value: DshJSON) {
        if let snapshot = DshSessionSnapshot(value) { self = .snapshot(snapshot); return }
        switch value["type"].string {
        case "event":
            if let event = DshSessionEvent(value["event"]) { self = .event(event); return }
        case "assistant-stream":
            if let frame = DshAssistantFrame(value["frame"]) { self = .assistant(frame); return }
        default:
            break
        }
        self = .unknown(value)
    }
}


// ===== from DshKit/DshEngine.swift =====

/// The eleven calls a chat client actually needs, plus the follow stream.
/// Everything else in the engine's API surface (`docs/api-schemas.json`) is optional for a first app.
public actor DshEngine {
    public enum PromptMode: String, Sendable {
        case queue
        case steer
    }

    public let origin: URL
    private let client: DshEngineClient
    private let mux: DshStreamMux
    private var authenticated = false
    private var token: String?

    public init(origin: URL, token: String? = nil) {
        self.origin = origin
        self.token = token
        self.client = DshEngineClient(origin: origin)
        self.mux = DshStreamMux(client: client)
    }

    public func authenticate() async throws {
        guard !authenticated else { return }
        try await client.authenticate(token: token)
        authenticated = true
    }

    public func updateToken(_ token: String?) async throws {
        self.token = token
        authenticated = false
        try await authenticate()
    }

    // MARK: - Sessions

    public func sessions() async throws -> [DshSessionSummary] {
        try await authenticate()
        let value = try await client.call("session/list", ["_request": [:]])
        // The host has used both a bare array and an object with a `sessions` field across versions.
        let rows = value.array.isEmpty ? value["sessions"].array : value.array
        return rows.compactMap { row in
            guard let id = row["id"].string ?? row["sessionId"].string else { return nil }
            return DshSessionSummary(
                id: id,
                title: row["title"].string ?? "新会话",
                workspaceId: row["workspaceId"].string,
                updatedAt: row["updatedAt"].double.map { Date(timeIntervalSince1970: $0 / 1000) },
                isRunning: row["running"].bool ?? row["isRunning"].bool ?? false
            )
        }
    }

    @discardableResult
    public func createSession(
        workspaceId: String? = nil,
        cwd: String? = nil,
        agentPreset: String? = nil
    ) async throws -> String {
        try await authenticate()
        var request: DshJSON = [:]
        if let workspaceId { request = request.setting("workspaceId", .string(workspaceId)) }
        if let cwd { request = request.setting("cwd", .string(cwd)) }
        if let agentPreset { request = request.setting("agentPreset", .string(agentPreset)) }

        let value = try await client.call("session/create", ["request": request])
        if let id = value.string { return id }
        if let id = value["sessionId"].string ?? value["id"].string { return id }
        throw DshEngineError(code: "session/create", message: "引擎没有返回会话 id", detail: value)
    }

    /// One backwards history page. `beforeSeq` is exclusive; pass `nil` for the newest page.
    public func page(
        sessionId: String,
        beforeSeq: Int? = nil,
        maxMessages: Int = 200,
        minTurns: Int = 2
    ) async throws -> (events: [DshSessionEvent], hasMore: Bool) {
        try await authenticate()
        var request: DshJSON = [
            "address": ["kind": "session", "sessionId": .string(sessionId)],
            "maxMessages": .number(Double(maxMessages)),
            "turnWindow": ["minMessages": .number(Double(minTurns)), "minTurns": .number(Double(minTurns))],
        ]
        if let beforeSeq { request = request.setting("beforeSeq", .number(Double(beforeSeq))) }

        let value = try await client.call("session/page", ["request": request])
        let events = value["records"].array.compactMap { record -> DshSessionEvent? in
            let wrapped = record["event"]
            return DshSessionEvent(wrapped.isNull ? record : wrapped)
        }
        return (events, value["hasMore"].bool ?? false)
    }

    // MARK: - Turns

    public func prompt(sessionId: String, text: String, mode: PromptMode = .queue) async throws {
        try await authenticate()
        try await client.call("session/prompt", ["request": [
            "requestId": .string(UUID().uuidString.lowercased()),
            "sessionId": .string(sessionId),
            "mode": .string(mode.rawValue),
            "content": .array([["type": "text", "text": .string(text)]]),
            "clientTimeZone": .string(TimeZone.current.identifier),
        ]])
    }

    public func cancel(sessionId: String) async throws {
        try await authenticate()
        try await client.call("session/cancel", ["request": ["sessionId": .string(sessionId)]])
    }

    public func rename(sessionId: String, title: String) async throws {
        try await authenticate()
        try await client.call("session/rename", ["request": [
            "sessionId": .string(sessionId),
            "title": .string(title),
        ]])
    }

    // MARK: - Questions

    // MARK: - Models

    /// Raw RPC passthrough (settings/update, credentials/set, …) — authenticates first.
    @discardableResult
    public func rawCall(_ method: String, _ args: DshJSON) async throws -> DshJSON {
        try await authenticate()
        return try await client.call(method, args)
    }

    public func modelCatalog() async throws -> DshJSON {
        try await authenticate()
        return try await client.call("models/catalog")
    }

    public func selectModel(sessionId: String, provider: String, model: String, reasoningEffort: String? = nil) async throws {
        try await authenticate()
        var request: DshJSON = [
            "sessionId": .string(sessionId),
            "provider": .string(provider),
            "model": .string(model),
        ]
        if let reasoningEffort { request = request.setting("reasoningEffort", .string(reasoningEffort)) }
        try await client.call("session/selectModel", ["request": request])
    }

    // MARK: - Follow

    /// Follow one Session. The opening snapshot carries the recent history, then committed events
    /// and (optionally) live assistant preview frames arrive in order.
    ///
    /// The caller is responsible for reconnecting after an error; reconnect with a short backoff.
    public func follow(
        sessionId: String,
        assistantStream: Bool = true,
        maxMessages: Int = 500
    ) async throws -> AsyncThrowingStream<DshFollowFrame, Error> {
        try await authenticate()
        let raw = mux.open("session/follow", ["request": [
            "address": ["kind": "session", "sessionId": .string(sessionId)],
            "assistantStream": .bool(assistantStream),
            "maxMessages": .number(Double(maxMessages)),
            "turnWindow": ["minMessages": 50, "minTurns": 2],
        ]])
        return AsyncThrowingStream<DshFollowFrame, Error> { continuation in
            let task = Task {
                do {
                    for try await value in raw { continuation.yield(DshFollowFrame(value)) }
                    continuation.finish()
                } catch {
                    continuation.finish(throwing: error)
                }
            }
            continuation.onTermination = { _ in task.cancel() }
        }
    }
}


// ===== session summary (from DshKit/ChatModel.swift) =====
public struct DshSessionSummary: Identifiable, Hashable, Sendable {
    public let id: String
    public let title: String
    public let workspaceId: String?
    public let updatedAt: Date?
    public let isRunning: Bool

    public init(id: String, title: String, workspaceId: String? = nil, updatedAt: Date? = nil, isRunning: Bool = false) {
        self.id = id
        self.title = title
        self.workspaceId = workspaceId
        self.updatedAt = updatedAt
        self.isRunning = isRunning
    }
}


// MARK: - DSH Engine Bridge
//
// When DSH mode is enabled (Settings → DSH Engine), a chat turn is driven by a
// DSH host instead of the built-in agent loop: the host owns the model, tools
// and the loop, and speaks HTTP RPC + a multiplexed WebSocket (DshEngine in
// dsh_support above). OpenMinis only renders its session events.

enum DshConfig {
    static let sessionMapKey = "dsh.sessionMap"

    static func mappedSession(for key: String) -> String? {
        (UserDefaults.standard.dictionary(forKey: sessionMapKey) as? [String: String])?[key]
    }

    static func setMappedSession(_ dshSid: String, for key: String) {
        var map = (UserDefaults.standard.dictionary(forKey: sessionMapKey) as? [String: String]) ?? [:]
        map[key] = dshSid
        UserDefaults.standard.set(map, forKey: sessionMapKey)
    }
}

/// DSH <-> native OpenMinis provider bridge: the DeepSeek API key comes from the
/// native Providers -> DeepSeek instance (Keychain); there is no DSH-only key field.
/// DSH <-> OpenMinis providers bridge: maps every enabled native provider instance with a
/// stored API key onto a DSH `llm-pi-ai` route named `om-<uuid-lowercased>` (no restart needed).
enum DshProviderBridge {
    struct Route {
        let instanceId: String
        let routeId: String
        let api: String
        let baseURL: String
        let apiKeyEnv: String
        let apiKey: String
    }

    @MainActor
    static func routeId(for instanceId: String) -> String {
        "om-" + instanceId.lowercased()
    }

    @MainActor
    static func instanceId(fromRouteId rid: String) -> String? {
        guard rid.lowercased().hasPrefix("om-") else { return nil }
        let tail = String(rid.dropFirst(3))
        return ProviderConfigStore.shared.instances.first(where: { $0.id.lowercased() == tail })?.id
    }

    /// OpenMinis ProviderType -> pi-ai wire protocol (nil = not supported by pi-ai).
    private static func piAPI(for t: ProviderType) -> String? {
        switch t {
        case .openAI, .openRouter, .xAI, .kimiCode, .githubCopilot: return "openai-completions"
        case .openAIResponses: return "openai-responses"
        case .anthropic: return "anthropic-messages"
        case .gemini: return "google-generative-ai"
        default: return nil     // .antigravity / .unsupported: no pi-ai route
        }
    }

    private static func defaultBaseURL(for t: ProviderType) -> String {
        switch t {
        case .anthropic: return "https://api.anthropic.com"
        case .gemini: return "https://generativelanguage.googleapis.com/v1beta"
        case .openRouter: return "https://openrouter.ai/api/v1"
        case .xAI: return "https://api.x.ai/v1"
        case .kimiCode: return "https://api.kimi.com/coding/v1"
        case .githubCopilot: return "https://api.individual.githubcopilot.com"
        default: return "https://api.openai.com/v1"
        }
    }

    private static func apiKeyEnv(for instanceId: String) -> String {
        "OM_" + instanceId.uppercased().replacingOccurrences(of: "-", with: "_") + "_API_KEY"
    }

    @MainActor
    static func routes() -> [Route] {
        var out: [Route] = []
        for inst in ProviderConfigStore.shared.instances where inst.isEnabled {
            guard let api = piAPI(for: inst.providerType) else { continue }
            let key = (ProviderKeychainHelper.loadAPIKey(instanceId: inst.id) ?? "").trimmingCharacters(in: .whitespacesAndNewlines)
            guard !key.isEmpty else { continue }
            let defBase = defaultBaseURL(for: inst.providerType)
            let custom = (inst.customBaseURL ?? "").trimmingCharacters(in: .whitespacesAndNewlines)
            let url = custom.isEmpty ? defBase : inst.resolvedBaseURL(default: defBase).url
            out.append(Route(instanceId: inst.id, routeId: routeId(for: inst.id), api: api, baseURL: url,
                             apiKeyEnv: apiKeyEnv(for: inst.id), apiKey: key))
        }
        return out
    }

    /// pi-ai model profiles for a provider: derived from the native ModelEntry list.
    @MainActor
    static func modelsJSON(for inst: ProviderInstance) -> DshJSON {
        let entries = ProviderConfigStore.shared.modelEntries.filter { $0.providerInstanceId == inst.id && !$0.isHidden }
        let arr: [DshJSON] = entries.map { e in
            var m: DshJSON = ["id": .string(e.baseModel.id),
                              "name": .string(e.overrides.displayName ?? e.baseModel.displayName)]
            if let ctx = e.overrides.contextWindow ?? e.baseModel.contextWindow, ctx > 0 { m = m.setting("contextWindow", .number(Double(ctx))) }
            if let mx = e.overrides.maxOutputTokens ?? e.baseModel.maxOutputTokens, mx > 0 { m = m.setting("maxTokens", .number(Double(mx))) }
            return m
        }
        return .array(arr)
    }

    private static var lastFingerprint: String?

    @MainActor
    private static func fingerprint() -> String {
        var parts: [String] = []
        for inst in ProviderConfigStore.shared.instances where inst.isEnabled {
            guard let api = piAPI(for: inst.providerType) else { continue }
            let key = (ProviderKeychainHelper.loadAPIKey(instanceId: inst.id) ?? "").trimmingCharacters(in: .whitespacesAndNewlines)
            let entries = ProviderConfigStore.shared.modelEntries.filter { $0.providerInstanceId == inst.id && !$0.isHidden }
            let ms = entries.map { "\($0.baseModel.id):\($0.overrides.displayName ?? $0.baseModel.displayName):\($0.overrides.contextWindow ?? $0.baseModel.contextWindow ?? -1):\($0.overrides.maxOutputTokens ?? $0.baseModel.maxOutputTokens ?? -1)" }.joined(separator: ",")
            parts.append([inst.id, inst.label, api, inst.customBaseURL ?? "", key, ms].joined(separator: "|"))
        }
        return parts.joined(separator: "||")
    }

    /// Push provider config (`settings/update` ns `llm-pi-ai`) + credentials (`credentials/set`) to the
    /// DSH host. Fingerprint-gated: unchanged config does zero RPC (pass force to re-push after restart).
    @MainActor
    static func sync(using engine: DshEngine, force: Bool = false) async {
        let fp = fingerprint()
        if !force && fp == lastFingerprint { return }
        let rs = routes()
        var providers: [String: DshJSON] = [:]
        for r in rs {
            guard let inst = ProviderConfigStore.shared.instances.first(where: { $0.id == r.instanceId }) else { continue }
            var pconfig: DshJSON = [
                "api": .string(r.api),
                "baseURL": .string(r.baseURL),
                "apiKeyEnv": .string(r.apiKeyEnv),
                "displayName": .string(inst.label),
            ]
            let ms = modelsJSON(for: inst)
            if !ms.array.isEmpty { pconfig = pconfig.setting("models", ms) }
            providers[r.routeId] = pconfig
        }
        for r in rs {
            _ = try? await engine.rawCall("credentials/set", ["ref": .string(r.apiKeyEnv), "value": .string(r.apiKey)])
        }
        if !providers.isEmpty {
            _ = try? await engine.rawCall("settings/update", ["ns": .string("llm-pi-ai"), "patch": ["providers": .object(providers)]])
        }
        lastFingerprint = fp
    }

    /// Legacy env fallback when launching the host: DeepSeek instance key if present.
    @MainActor
    static func deepSeekAPIKey() -> String {
        guard let inst = ProviderConfigStore.shared.instances.first(where: { inst in
            inst.isEnabled && inst.providerType == .openAI &&
            ((inst.customBaseURL ?? "").contains("api.deepseek.com") || inst.label.lowercased().contains("deepseek"))
        }) else { return "" }
        return (ProviderKeychainHelper.loadAPIKey(instanceId: inst.id) ?? "").trimmingCharacters(in: .whitespacesAndNewlines)
    }
}

extension AIChatViewModel {
    /// Entry point replacing the direct runAgentLoop calls in AIChatViewModel+Send:
    /// DSH mode swaps the engine, everything else stays the built-in loop.
    func runTurnLoop(resumingAt existingMsgIdx: Int? = nil, committedBlocks: Int? = nil) async throws {
        // S14: DSH is the default (and only) engine.
        try await runDshLoop()
    }

    /// Sync DSH's `models/catalog` into the native provider model entries: each catalog group id is
    /// a route `om-<instance-uuid>` -> write that group's models as ModelEntry rows on that instance.
    /// Then bind the catalog default if this session has no valid binding, and select the bound entry in DSH.
    @MainActor
    func dshSyncModelCatalog(using engine: DshEngine, dshSessionId: String) async {
        await DshProviderBridge.sync(using: engine)
        guard let catalog = try? await engine.modelCatalog() else { return }
        let groups = catalog["groups"].array
        let dflt = catalog["default"]
        let defProvider = dflt["provider"].string ?? ""
        let defModel = dflt["model"].string ?? ""

        for g in groups {
            let rid = g["id"].string ?? ""
            guard let iid = DshProviderBridge.instanceId(fromRouteId: rid) else { continue }
            let instLabel = ProviderConfigStore.shared.instances.first(where: { $0.id == iid })?.label ?? rid
            for m in g["models"].array {
                guard let mid = m["id"].string, !mid.isEmpty else { continue }
                let reasoningFlag: Bool? = m["reasoning"].isNull ? nil : true
                let mdl = LLMModel(id: mid, displayName: m["name"].string ?? mid, provider: instLabel,
                                   supportsReasoning: reasoningFlag)
                _ = ProviderConfigStore.shared.addEntry(ModelEntry(providerInstanceId: iid, model: mdl))
            }
        }

        // If this session has no valid binding yet, bind the catalog default (native picker shows it selected).
        if let sid = sessionId, !defModel.isEmpty,
           let iid = DshProviderBridge.instanceId(fromRouteId: defProvider) {
            let ref = ProviderConfigStore.shared.binding(for: sid)?.primarySource.preferredReference
            let hasValid = ref.map { r in ProviderConfigStore.shared.modelEntries.contains { $0.id == r } } ?? false
            if !hasValid, let e = ProviderConfigStore.shared.modelEntries.first(where: { $0.id == "\(iid)/\(defModel)" }) {
                ProviderConfigStore.shared.setBinding(
                    SessionModelBinding(sessionId: sid,
                                        primarySource: .directEntry(modelEntryId: e.uuid, compositeKey: e.id),
                                        subModelSource: nil),
                    for: sid)
            }
        }

        // Tell DSH which model the native selection corresponds to (route id = om-<instance lowercased>).
        if let entry = resolveCurrentEntry() {
            let rid = DshProviderBridge.routeId(for: entry.providerInstanceId)
            try? await engine.selectModel(sessionId: dshSessionId, provider: rid, model: entry.baseModel.id)
        }
    }

    /// DSH drives the agent loop; we render its session events into the chat.
    func runDshLoop() async throws {
        // Append the assistant bubble first so the error epilogue can attach to it.
        let assistant = ChatMessage(role: .assistant, content: "")
        assistant.isAwaitingModelResponse = true
        messages.append(assistant)
        scrollToBottomSignal.send()

        // Same native check as the built-in agent loop: no configured model ->
        // the standard "add a provider" error bubble.
        guard resolveCurrentEntry() != nil else {
            assistant.error = AppLocalized("No model configured. Add a provider in Settings.")
            assistant.isAwaitingModelResponse = false
            return
        }

        let engine: DshEngine
        do {
            engine = try await DshLocalEngine.shared.ensureEngine()
        } catch {
            logger.warning("\u{1F7E3}DSH engine start failed: \(error.localizedDescription)")
            assistant.error = AppLocalized("The server gave an unexpected response.")
            assistant.isAwaitingModelResponse = false
            return
        }

        let text = messages.last(where: { $0.role == .user })?.content ?? ""
        let omKey = sessionId ?? "default"

        var activeSession: String?
        var toolBlocks: [String: AssistantBlock] = [:]
        var liveText: AssistantBlock?
        var liveThinking: AssistantBlock?
        var sawTurnEnd = false

        func dropLivePreview() {
            if let b = liveText {
                assistant.blocks.removeAll { $0 === b }
                liveText = nil
            }
            if let b = liveThinking {
                assistant.blocks.removeAll { $0 === b }
                liveThinking = nil
            }
        }

        do {
            try await engine.authenticate()

            let dshSid: String
            if let mapped = DshConfig.mappedSession(for: omKey) {
                dshSid = mapped
            } else {
                dshSid = try await engine.createSession()
                DshConfig.setMappedSession(dshSid, for: omKey)
            }
            activeSession = dshSid

            // Native model picker <-> DSH: mirror the DSH catalog into the native DeepSeek
            // provider's model entries, then select the currently-bound entry in DSH.
            await dshSyncModelCatalog(using: engine, dshSessionId: dshSid)

            let stream = try await engine.follow(sessionId: dshSid, assistantStream: true)
            // Give the follow stream a moment to attach before the prompt is queued,
            // so no early event can land before the snapshot cursor.
            try await Task.sleep(nanoseconds: 300_000_000)
            try await engine.prompt(sessionId: dshSid, text: text)

            for try await frame in stream {
                try Task.checkCancellation()

                switch frame {
                case .snapshot:
                    continue

                case .assistant(let f):
                    switch f.kind {
                    case .start:
                        dropLivePreview()
                    case .chunk:
                        guard let delta = f.textDelta else { continue }
                        if f.isReasoning {
                            if liveThinking == nil {
                                let b = AssistantBlock(kind: .thinking, content: "")
                                assistant.blocks.append(b)
                                liveThinking = b
                            }
                            liveThinking?.content += delta
                        } else {
                            if liveText == nil {
                                let b = AssistantBlock(kind: .text, content: "")
                                assistant.blocks.append(b)
                                liveText = b
                            }
                            liveText?.content += delta
                        }
                    case .end:
                        if f.outcome == "abandoned" { dropLivePreview() }
                    default:
                        break
                    }

                case .event(let ev):
                    guard ev.isAppend else { continue }
                    switch ev.type {
                    case "assistant/message":
                        dropLivePreview()
                        Self.dshApplyAssistantMessage(ev, to: assistant, toolBlocks: &toolBlocks)
                    case "tool/result":
                        Self.dshApplyToolResult(ev, toolBlocks: toolBlocks)
                    case "turn/end":
                        let reason = ev.data["reason"]
                        let kind = reason["kind"].string ?? "completed"
                        if kind != "completed" && kind != "max-tokens" && kind != "aborted" {
                            let rawMsg = reason["error"]["message"].string ?? ""
                            logger.warning("\u{1F7E3}DSH turn ended with error kind=\(kind) message=\(rawMsg)")
                            let lower = rawMsg.lowercased()
                            if lower.contains("missing_credential") || lower.contains("api key") || lower.contains("unauthor") || lower.contains("401") || lower.contains("auth") {
                                assistant.error = AppLocalized("No model configured. Add a provider in Settings.")
                            } else {
                                assistant.error = AppLocalized("The server gave an unexpected response.")
                            }
                        }
                        sawTurnEnd = true
                    default:
                        break
                    }

                case .unknown:
                    continue
                }

                if sawTurnEnd { break }
            }
        } catch is CancellationError {
            if let sid = activeSession {
                let eng = engine
                Task { try? await eng.cancel(sessionId: sid) }
            }
            throw CancellationError()
        } catch {
            logger.warning("\u{1F7E3}DSH loop error: \(error.localizedDescription)")
            assistant.error = AppLocalized("The server gave an unexpected response.")
        }

        dropLivePreview()
        assistant.isAwaitingModelResponse = false
        for block in assistant.blocks where block.toolStatus == .running {
            block.toolStatus = .cancelled
        }
        let joined = assistant.blocks.filter { $0.kind == .text }.map { $0.content }.joined()
        if !joined.isEmpty { assistant.content = joined }

        logger.info("🟣DSH turn finished session=\(self.sessionId ?? "nil") blocks=\(assistant.blocks.count) ended=\(sawTurnEnd)")
    }

    static func dshApplyAssistantMessage(_ ev: DshSessionEvent, to assistant: ChatMessage, toolBlocks: inout [String: AssistantBlock]) {
        let content = ev.data["message"]["content"].array
        for part in content {
            switch part["type"].string {
            case "text":
                guard let t = part["text"].string, !t.isEmpty else { continue }
                assistant.blocks.append(AssistantBlock(kind: .text, content: t))
            case "reasoning":
                guard let t = part["text"].string, !t.isEmpty else { continue }
                assistant.blocks.append(AssistantBlock(kind: .thinking, content: t))
            case "tool-call":
                let callID = part["id"].string ?? UUID().uuidString
                let name = part["name"].string ?? "tool"
                let args: String
                if let s = part["arguments"].string {
                    args = s
                } else {
                    args = part["arguments"].encodedString()
                }
                let kind = blockKind(forDshTool: name, argsJSON: args)
                let block = AssistantBlock(kind: kind, content: "", toolStatus: .running, toolUseId: callID)
                block.toolInputArgs = args
                block.toolStartTime = Date()
                assistant.blocks.append(block)
                toolBlocks[callID] = block
            default:
                break
            }
        }
        let usage = ev.data["usage"]
        if usage["inputTokens"].int != nil {
            var u = TokenUsage()
            u.inputTokens = usage["inputTokens"].int ?? 0
            u.outputTokens = usage["outputTokens"].int ?? 0
            u.cacheReadTokens = usage["cacheReadTokens"].int ?? 0
            u.cacheCreationTokens = usage["cacheWriteTokens"].int ?? 0
            assistant.usage = u
        }
        assistant.isAwaitingModelResponse = true
    }

    static func dshApplyToolResult(_ ev: DshSessionEvent, toolBlocks: [String: AssistantBlock]) {
        let message = ev.data["message"]
        let callID = message["toolCallId"].string ?? message["source"]["callId"].string ?? ""
        guard let block = toolBlocks[callID] else { return }
        let text = message["content"].array.compactMap { $0["text"].string }.joined()
        block.content = text
        let isError = message["isError"].bool ?? false
        block.toolStatus = isError ? .failed(message: text) : .success
        if let start = block.toolStartTime {
            block.toolDuration = Date().timeIntervalSince(start)
        }
    }

    static func blockKind(forDshTool name: String, argsJSON: String) -> AssistantBlockKind {
        let args = ((try? JSONSerialization.jsonObject(with: Data(argsJSON.utf8))) as? [String: Any]) ?? [:]
        switch name {
        case "bash", "shell":
            return .shellTool(command: args["command"] as? String ?? args["cmd"] as? String ?? "")
        case "read", "read_file":
            return .fileReadTool(path: args["path"] as? String ?? args["file_path"] as? String ?? "")
        case "write", "write_file":
            return .fileWriteTool(path: args["path"] as? String ?? args["file_path"] as? String ?? "")
        case "edit", "edit_file":
            return .fileEditTool(path: args["path"] as? String ?? args["file_path"] as? String ?? "")
        case "read_image":
            return .readImageTool(path: args["path"] as? String ?? "")
        default:
            return .info
        }
    }
}

// MARK: - Built-in DSH engine (runs inside the app's iSH shell)

@MainActor
final class DshLocalEngine {
    static let shared = DshLocalEngine()

    static let linuxSharedDir = "/var/minis/shared"
    static let linuxDir = "/var/minis/shared/dsh-engine"
    static let linuxPayload = "/var/minis/shared/dsh-engine.tar.gz"
    static let originString = "http://127.0.0.1:9923"

    private var engine: DshEngine?
    private var token: String?
    private var startFailure: String?

    enum LocalEngineError: LocalizedError {
        case payloadMissing
        case kernelNotBooted
        case startFailed(String)

        var errorDescription: String? {
            switch self {
            case .payloadMissing:
                return "The built-in engine files are missing from this build. Reinstall the app and try again."
            case .kernelNotBooted:
                return "The shell runtime is not ready yet. Try again in a moment."
            case .startFailed(let why):
                return "The engine could not start. \(why)"
            }
        }
    }

    var isStarted: Bool { engine != nil }

    /// Idempotent background warm-up (launch / foreground). Never surfaces UI errors.
    func prewarm() {
        Task(priority: .utility) { _ = try? await ensureEngine() }
    }

    private var hostEngineDir: URL {
        AIChatViewModel.minisSharedPersistentDir.appendingPathComponent("dsh-engine", isDirectory: true)
    }

    private var hostPayloadFile: URL {
        AIChatViewModel.minisSharedPersistentDir.appendingPathComponent("dsh-engine.tar.gz")
    }

    private func shellQuote(_ s: String) -> String {
        "'" + s.replacingOccurrences(of: "'", with: "'\\''") + "'"
    }

    /// Make sure the engine is unpacked and its local web host is running.
    private var pendingEnsure: Task<DshEngine, Error>?

    /// Single-flight: concurrent callers (prewarm + .active + first message) share one unpack/start.
    func ensureEngine() async throws -> DshEngine {
        if let engine { return engine }
        if let p = pendingEnsure { return try await p.value }
        let t = Task { @MainActor in try await self.ensureEngineImpl() }
        pendingEnsure = t
        defer { pendingEnsure = nil }
        return try await t.value
    }

    private func ensureEngineImpl() async throws -> DshEngine {
        if let engine { return engine }

        let fm = FileManager.default
        let nodePath = hostEngineDir.appendingPathComponent("node").path
        let binPath = hostEngineDir.appendingPathComponent("dsh/lib/bin.js").path
        let libgccPath = hostEngineDir.appendingPathComponent("libgcc_s.so.1").path
        let needsExtract = !(fm.fileExists(atPath: nodePath) && fm.fileExists(atPath: binPath) && fm.fileExists(atPath: libgccPath))

        if needsExtract {
            let payloadPath = hostPayloadFile.path
            if !fm.fileExists(atPath: payloadPath) {
                let src = Bundle.main.bundleURL.appendingPathComponent("dsh-engine.tar.gz").path
                guard fm.fileExists(atPath: src) else { throw LocalEngineError.payloadMissing }
                try fm.createDirectory(at: AIChatViewModel.minisSharedPersistentDir, withIntermediateDirectories: true)
                try? fm.removeItem(atPath: payloadPath)
                try fm.copyItem(atPath: src, toPath: payloadPath)
            }
        }

        // Wait for the iSH kernel (booted at app launch, sometimes still starting).
        var waited = 0
        while !ISHKernel.shared.isBooted && waited < 120 {
            try await Task.sleep(nanoseconds: 500_000_000)
            waited += 1
        }
        guard ISHKernel.shared.isBooted else { throw LocalEngineError.kernelNotBooted }

        // Make sure the shared folder is mounted in the guest and any file we
        // wrote from the host side (the payload) is registered in fakefs metadata.
        await ISHExecutionCoordinator.shared.ensureMounted(for: "dsh-engine")
        if needsExtract {
            _ = await ISHExecutionCoordinator.shared.registerFakefsMetadataRecursively(
                for: AIChatViewModel.minisSharedPersistentDir,
                linuxPrefix: Self.linuxSharedDir)
        }

        // Stage 1: unpack the payload as its own command, with its own (long)
        // timeout, so a slow unpack can't eat the server's timeout budget and
        // its failure output is visible.
        if needsExtract && token == nil {
            let extractCommand = "cd \(Self.linuxSharedDir) && tar xzf dsh-engine.tar.gz"
            let r = try await ISHExecutionCoordinator.shared.execute(
                sessionId: "dsh-engine",
                command: extractCommand,
                timeout: 900,
                ownerId: "dsh-engine",
                lineCallback: { _ in },
                pidCallback: { _ in }
            )
            if r.exitCode != 0 {
                throw LocalEngineError.startFailed("unpack failed (code \(r.exitCode)): \(Self.tailText(r.output))")
            }
        }

        if token == nil {
            var command = "cd \(Self.linuxDir)/dsh && LD_LIBRARY_PATH=\(Self.linuxDir) DSH_HOME=\(Self.linuxDir)/home "
            let apiKey = DshProviderBridge.deepSeekAPIKey()
            if !apiKey.isEmpty {
                command += "DEEPSEEK_API_KEY=\(shellQuote(apiKey)) "
            }
            command += "\(Self.linuxDir)/node lib/bin.js web --host 127.0.0.1 --port 9923 --no-open"

            startFailure = nil
            Task { [weak self] in
                do {
                    let result = try await ISHExecutionCoordinator.shared.execute(
                        sessionId: "dsh-engine",
                        command: command,
                        timeout: 7 * 24 * 3600,
                        ownerId: "dsh-engine",
                        lineCallback: { line in
                            Task { @MainActor in self?.handleLine(line) }
                        },
                        pidCallback: { _ in }
                    )
                    if result.exitCode != 0 {
                        Task { @MainActor in
                            if self?.token == nil {
                                self?.startFailure = "engine exited (code \(result.exitCode)): \(Self.tailText(result.output))"
                            }
                        }
                    }
                } catch {
                    Task { @MainActor in self?.startFailure = error.localizedDescription }
                }
            }

            var ticks = 0
            while token == nil && ticks < 1800 {
                if let f = startFailure { throw LocalEngineError.startFailed(f) }
                try await Task.sleep(nanoseconds: 500_000_000)
                ticks += 1
            }
            guard let token else { throw LocalEngineError.startFailed("timed out waiting for the engine") }
            self.token = token
        }

        guard let tok = token, let url = URL(string: Self.originString) else {
            throw LocalEngineError.startFailed("bad origin")
        }
        let eng = DshEngine(origin: url, token: tok)
        engine = eng
        await DshProviderBridge.sync(using: eng, force: true)
        return eng
    }

    private static func tailText(_ s: String, _ n: Int = 260) -> String {
        let t = s.trimmingCharacters(in: .whitespacesAndNewlines)
        if t.isEmpty { return "(no output)" }
        return t.count > n ? "..." + String(t.suffix(n)) : t
    }

    private func handleLine(_ line: String) {
        if let range = line.range(of: "?token=") {
            let t = line[range.upperBound...].trimmingCharacters(in: .whitespacesAndNewlines)
            if let space = t.firstIndex(where: { $0 == " " || $0 == "\t" }) {
                let cut = String(t[..<space])
                if !cut.isEmpty { token = cut }
            } else if !t.isEmpty {
                token = t
            }
        }
        if line.contains("startup failed") && token == nil && startFailure == nil {
            startFailure = line
        }
    }
}
