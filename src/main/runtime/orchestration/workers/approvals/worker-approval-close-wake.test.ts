// Approval close records update the UI without waking the coordinator on an echo; only the
// approval prompt itself (and terminal-only escalations) wakes immediately, while a person's UI
// answer rides along on the coordinator's next real wake.
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import {
  createOrcaSessionId,
  formatOrcaSessionAddress
} from '../../../../../shared/agent-session/identity/orca-session-address'
import { orchestrationMailNotice } from '../../../../../shared/agent-session/journal/agent-session-message-source'
import type { AgentJournalMessageItem } from '../../../../../shared/agent-session/journal/agent-session-journal-types'
import {
  REMOTE_OWNED_WIRE_VERSION,
  type RemoteOwnedWorkerMail
} from '../../../../../shared/orchestration/remote-owned-wire'
import {
  closedApproval,
  type WorkerApprovalPayload
} from '../../../../../shared/orchestration/approvals/worker-approval-payload'
import type { StructuredSendAnswer } from '../../../../native-chat/agent-session-journal/journal-mail-observation'
import { readCrewApprovals } from '../../crew/crew-query'
import { OrchestrationDb } from '../../db/orchestration-db'
import '../../db/contract-constants'
import '../../db/messages/mailbox-routing-page'
import '../../db/dispatch-row-writer'
import '../../db/attempt-outcome-projection'
import { importRemoteOwnedItem } from '../../db/remote-owned/remote-owned-import'
import { openRemoteRunLink, remoteServerPin } from '../../db/remote-owned/remote-run-links'
import {
  selectOrchestrationPointerBatch,
  selectOrchestrationPointerMessageIds,
  selectOrchestrationPointerSequence
} from '../../mailbox/terminal-pointer/mailbox-pointer-eligibility'
import { STRUCTURED_MAIL_COALESCE_MS } from '../../mailbox/structured-mail/structured-mail-coalesce'
import { OrchestrationStructuredMailboxPointerDelivery } from '../../mailbox/structured-pointer/structured-mailbox-pointer-delivery'
import type { StructuredMailboxPointerHost } from '../../mailbox/structured-pointer/structured-mailbox-pointer-host-contract'
import { answerWorkerApproval } from '../../../rpc/methods/orchestration/worker/worker-approval-answer'
import {
  approvalReportId,
  reportWorkerApprovalClosed,
  sendWorkerReport
} from '../turn-stops/worker-turn-stop-report'
import { approvalReportId as approvalReportIdKind } from './worker-approval-report'

const COORDINATOR_SESSION = createOrcaSessionId(() => '22222222-2222-4222-8222-222222222222')
const COORDINATOR_ADDRESS = formatOrcaSessionAddress(COORDINATOR_SESSION)
const WORKER_HANDLE = 'term_worker_1'

type WakeCard = {
  operationId: string
  body: AgentJournalMessageItem
  atMs: number
}

class CoordinatorChat {
  readonly wakes: WakeCard[] = []
  private readonly cards = new Map<string, AgentJournalMessageItem>()

  host(): StructuredMailboxPointerHost {
    const observe = (operationId: string): StructuredSendAnswer =>
      this.cards.has(operationId) ? { kind: 'accepted' } : { kind: 'absent' }
    return {
      send: async (input) => {
        if (!input.stillOwed()) {
          return { kind: 'obsolete' }
        }
        if (!this.cards.has(input.operationId)) {
          this.cards.set(input.operationId, input.body)
          this.wakes.push({ operationId: input.operationId, body: input.body, atMs: Date.now() })
        }
        input.admitted?.()
        return { kind: 'sent', state: 'accepted' }
      },
      observe: async (_sessionId, operationId) => observe(operationId),
      observeMail: async (attempt) => ({
        epoch: 'epoch-1',
        state: observe(attempt.operation_id),
        body: this.cards.get(attempt.operation_id) ?? null,
        withdrawal: 'unknown'
      }),
      wakeQueue: () => undefined,
      withdraw: async (_sessionId, operationId) => observe(operationId),
      idle: async () => true,
      currentFence: () => 1,
      watchJournal: () => () => undefined
    }
  }

  deliveredIds(): string[][] {
    return this.wakes.map(
      (wake) =>
        orchestrationMailNotice(wake.body.from)?.messages.map(({ messageId }) => messageId) ?? []
    )
  }
}

async function drain(ms = 0): Promise<void> {
  await vi.advanceTimersByTimeAsync(ms)
  for (let turn = 0; turn < 10; turn++) {
    await new Promise<void>((resolve) => setImmediate(resolve))
    await vi.advanceTimersByTimeAsync(0)
  }
}

describe('worker approval close coordinator wake suppression', () => {
  let db: OrchestrationDb
  let chat: CoordinatorChat
  let runId: string
  let runMailbox: string
  let taskId: string
  let dispatchId: string
  let delivery: OrchestrationStructuredMailboxPointerDelivery<{ typeFilter: string[] | undefined }>

  beforeEach(() => {
    vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout', 'Date'] })
    vi.setSystemTime(new Date('2026-12-17T06:00:00.000Z'))
    db = new OrchestrationDb(':memory:')
    chat = new CoordinatorChat()
    const run = db.createRun({
      objective: 'verify approval close wake behavior',
      coordinatorHandle: COORDINATOR_ADDRESS,
      coordinatorPaneKey: null,
      coordinatorOrcaSessionId: COORDINATOR_SESSION
    })
    runId = run.id
    runMailbox = `run:${runId}`
    taskId = db.createTask({ runId, spec: 'run verification command' }).id
    dispatchId = db.createDispatchContext({
      taskId,
      assigneeHandle: WORKER_HANDLE,
      creator: { kind: 'session', orcaSessionId: COORDINATOR_SESSION },
      maxDepth: Number.MAX_SAFE_INTEGER
    }).id
    delivery = new OrchestrationStructuredMailboxPointerDelivery({
      getDb: () => db,
      getMessageWaiters: () => undefined,
      resolveStructuredTarget: (handle) =>
        handle === runMailbox ? { sessionId: COORDINATOR_SESSION, dispatchId: null } : null,
      mailboxEnded: () => false,
      unresolvedCustody: () => 'elsewhere',
      getCliCommand: () => 'orca',
      senderSnapshot: () => ({ name: 'worker', agent: null }),
      host: chat.host()
    })
  })

  afterEach(() => {
    db.close()
    vi.useRealTimers()
  })

  function openApprovalPayload(approvalId: string): WorkerApprovalPayload {
    return {
      v: 1,
      approvalId,
      state: 'open',
      worker: { handle: WORKER_HANDLE, dispatchId, taskId },
      allowedActions: ['allow', 'deny'],
      summary: { title: 'Run pnpm test', detail: 'pnpm test', reason: null }
    }
  }

  function reportPrompt(approval: WorkerApprovalPayload): string {
    const id = approvalReportId(dispatchId, approval.approvalId)
    const dispatch = db.getDispatchContextById(dispatchId)!
    const sent = sendWorkerReport(
      db,
      { kind: 'local', dispatch },
      {
        from: WORKER_HANDLE,
        reason: 'needs-input',
        lastOutput: undefined,
        approval
      },
      id,
      {
        getDb: () => db,
        isWaitingForMail: () => false,
        notify: (handle) => {
          delivery.deliverForHandle(handle)
        },
        isChatMailbox: () => true,
        coordinatorApprovals: () => true
      }
    )
    expect(sent).toBe(true)
    return id
  }

  function answerApproval(
    approval: WorkerApprovalPayload,
    answeredBy: 'coordinator' | 'person'
  ): Promise<Awaited<ReturnType<typeof answerWorkerApproval>>> {
    return answerWorkerApproval(
      {
        dispatch: dispatchId,
        prompt: approval.approvalId,
        decision: 'allow',
        ...(answeredBy === 'coordinator' ? { reason: 'Safe test command' } : {})
      },
      {
        runtime: {
          getOrchestrationDb: () => db,
          notifyMessageArrived: (handle) => {
            delivery.deliverForHandle(handle)
          },
          // oxlint-disable-next-line typescript/consistent-type-assertions -- SAFETY: answerWorkerApproval calls only isHeld and answer on terminalWorkerApprovals.
          terminalWorkerApprovals: {
            isHeld: () => true,
            answer: async () => ({
              ok: true,
              approval,
              optionLabel: 'Allow',
              reasonDelivered: true
            })
          } as unknown as Parameters<
            typeof answerWorkerApproval
          >[1]['runtime']['terminalWorkerApprovals']
        }
      },
      { answeredBy, reason: answeredBy === 'coordinator' ? 'Safe test command' : null }
    )
  }

  it('wakes immediately on the approval prompt, then produces no coordinator wake when the coordinator answers itself', async () => {
    const approval = openApprovalPayload('apr_self_1')
    const promptId = reportPrompt(approval)
    await drain()

    // 1. The approval prompt wakes the coordinator immediately.
    expect(chat.deliveredIds()).toEqual([[promptId]])

    // 2. The coordinator answers the approval itself.
    const receipt = await answerApproval(approval, 'coordinator')
    expect(receipt).toMatchObject({ approvalId: approval.approvalId, decision: 'allow' })

    // Advance past the 2 s FYI burst window: no second wake should occur.
    await drain(STRUCTURED_MAIL_COALESCE_MS + 1_000)
    expect(chat.deliveredIds()).toEqual([[promptId]])

    // The closing row is stored read/delivered so future wakes do not replay it, while UI receipts see it.
    const closedId = approvalReportIdKind(dispatchId, approval.approvalId, 'closed')
    const closedRow = db.getMessageById(closedId)
    expect(closedRow).toMatchObject({
      subject: 'Worker approval answered',
      read: 1,
      delivered_at: expect.any(String)
    })
    expect(readCrewApprovals(db, [runMailbox])).toMatchObject([
      {
        approval: {
          approvalId: approval.approvalId,
          state: 'answered',
          outcome: { by: 'coordinator', decision: 'allow' }
        }
      }
    ])

    // A later real worker report wakes the coordinator with only the report, not the self-answered echo.
    const done = db.insertMessage({
      from: WORKER_HANDLE,
      to: runMailbox,
      subject: 'Tests passed',
      body: 'All green.',
      type: 'worker_done',
      runId,
      senderDispatchId: dispatchId
    })
    delivery.deliverForHandle(runMailbox)
    await drain()
    expect(chat.deliveredIds()).toEqual([[promptId], [done.id]])
  })

  it('produces no wake of its own when a person answers in the UI, and delivers the note with the next real wake', async () => {
    const approval = openApprovalPayload('apr_person_1')
    const promptId = reportPrompt(approval)
    await drain()
    expect(chat.deliveredIds()).toEqual([[promptId]])

    // Person clicks Allow in the UI.
    const receipt = await answerApproval(approval, 'person')
    expect(receipt).toMatchObject({ approvalId: approval.approvalId, decision: 'allow' })

    // No wake of its own, even past the 2 s FYI burst window.
    await drain(STRUCTURED_MAIL_COALESCE_MS + 1_000)
    expect(chat.deliveredIds()).toEqual([[promptId]])

    // An idle-edge redrive (or restart/journal redrive) with no new mail must still not wake the chat.
    delivery.deliverForHandle(runMailbox)
    await drain(STRUCTURED_MAIL_COALESCE_MS + 1_000)
    expect(chat.deliveredIds()).toEqual([[promptId]])

    // Closing row is unread/undelivered in the DB, and UI receipts show it immediately.
    const closedId = approvalReportIdKind(dispatchId, approval.approvalId, 'closed')
    const closedRow = db.getMessageById(closedId)
    expect(closedRow).toMatchObject({
      subject: 'Worker approval answered',
      read: 0,
      delivered_at: null
    })
    expect(readCrewApprovals(db, [runMailbox])).toMatchObject([
      {
        approval: {
          approvalId: approval.approvalId,
          state: 'answered',
          outcome: { by: 'person', decision: 'allow' }
        }
      }
    ])

    // Next real wake (worker's report) arrives immediately and carries the UI-answered note along with it.
    const done = db.insertMessage({
      from: WORKER_HANDLE,
      to: runMailbox,
      subject: 'Tests passed',
      body: 'All green.',
      type: 'worker_done',
      runId,
      senderDispatchId: dispatchId
    })
    delivery.deliverForHandle(runMailbox)
    await drain()
    expect(chat.deliveredIds()).toEqual([[promptId], [closedId, done.id]])
    expect(db.getMessageById(closedId)?.read).toBe(1)
  })

  it('never starts a terminal pointer wake or slept-agent wake for an unread approval close alone, and carries it with the next real mail', async () => {
    const approval = openApprovalPayload('apr_person_term_1')
    const promptId = reportPrompt(approval)
    db.markAsRead([promptId], { kind: 'terminal', handle: 'term_coord' })

    await answerApproval(approval, 'person')
    const closedId = approvalReportIdKind(dispatchId, approval.approvalId, 'closed')
    const selection = {
      db,
      mailboxHandle: runMailbox,
      waiters: undefined,
      reservedTypes: undefined
    }

    // Terminal lane redrive / hasDeliverableMail / slept-agent wake see no wakeable mail.
    expect(selectOrchestrationPointerBatch(selection).messages).toEqual([])
    expect(selectOrchestrationPointerSequence(selection)).toBeUndefined()
    expect(selectOrchestrationPointerMessageIds(selection)).toEqual([])

    // Once real mail arrives, the unread approval close rides along with it in sequence order.
    const done = db.insertMessage({
      from: WORKER_HANDLE,
      to: runMailbox,
      subject: 'Tests passed',
      body: 'All green.',
      type: 'worker_done',
      runId,
      senderDispatchId: dispatchId
    })
    expect(selectOrchestrationPointerBatch(selection).messages.map((m) => m.id)).toEqual([
      closedId,
      done.id
    ])
    expect(selectOrchestrationPointerSequence(selection)).toBe(done.sequence)
    expect(selectOrchestrationPointerMessageIds(selection)).toEqual([done.id])
  })

  it('still wakes immediately when an approval closes as terminal-only', async () => {
    const approval = openApprovalPayload('apr_terminal_only_1')
    const dispatch = db.getDispatchContextById(dispatchId)!
    reportWorkerApprovalClosed(
      db,
      dispatch,
      {
        from: WORKER_HANDLE,
        approval: closedApproval(approval, {
          by: 'terminal-only',
          decision: null,
          reason: null,
          reasonDelivered: false
        })
      },
      {
        notify: (handle) => {
          delivery.deliverForHandle(handle)
        }
      }
    )
    await drain()
    const closedId = approvalReportIdKind(dispatchId, approval.approvalId, 'closed')
    expect(chat.deliveredIds()).toEqual([[closedId]])
  })

  it('applies the same wake and handled rules when importing remote-owned approval closes', () => {
    const server = {
      environmentId: 'env_remote_1',
      name: 'Remote Studio',
      peerFingerprint: 'fp_server',
      homePeerFingerprint: 'fp_home',
      pairingRevision: 1
    }
    const link = openRemoteRunLink(db, runId, server)
    const pin = remoteServerPin(server)
    const remoteTaskId = 'task_remote_1'
    const remoteDispatchId = 'ctx_remote_1'

    const importApproval = (
      sequence: number,
      approval: WorkerApprovalPayload,
      kind: 'open' | 'closed',
      escalation = kind === 'open'
    ) => {
      const id = approvalReportIdKind(remoteDispatchId, approval.approvalId, kind)
      const mail: RemoteOwnedWorkerMail = {
        v: REMOTE_OWNED_WIRE_VERSION,
        id,
        homeRunId: runId,
        peerRunId: 'run_peer_1',
        dispatchId: remoteDispatchId,
        taskId: remoteTaskId,
        message: {
          from: WORKER_HANDLE,
          type: escalation ? 'escalation' : 'status',
          subject:
            kind === 'open' ? 'Worker is waiting for permission' : 'Worker approval answered',
          body: kind === 'open' ? 'Permission prompt' : 'Allowed',
          priority: escalation ? 'high' : 'normal',
          payload: JSON.stringify({
            taskId: remoteTaskId,
            dispatchId: remoteDispatchId,
            handle: WORKER_HANDLE,
            approval
          }),
          threadId: null,
          replyTo: null
        }
      }
      return {
        id,
        imported: importRemoteOwnedItem(db, pin, {
          conversationId: link.conversation_id,
          sequence,
          messageId: id,
          kind: 'worker_mail',
          payload: JSON.stringify(mail)
        })
      }
    }

    const open1: WorkerApprovalPayload = {
      v: 1,
      approvalId: 'apr_rem_self',
      state: 'open',
      worker: { handle: WORKER_HANDLE, dispatchId: remoteDispatchId, taskId: remoteTaskId },
      allowedActions: ['allow', 'deny'],
      summary: { title: 'Run check', detail: null, reason: null }
    }
    const openResult = importApproval(1, open1, 'open')
    expect(openResult.imported).toEqual({ to: runMailbox, type: 'escalation' })

    const selfClosed = importApproval(
      2,
      closedApproval(open1, {
        by: 'coordinator',
        decision: 'allow',
        reason: 'ok',
        reasonDelivered: true
      }),
      'closed'
    )
    expect(selfClosed.imported).toBeUndefined()
    expect(db.getMessageById(selfClosed.id)).toMatchObject({
      read: 1,
      delivered_at: expect.any(String)
    })

    const open2: WorkerApprovalPayload = { ...open1, approvalId: 'apr_rem_person' }
    expect(importApproval(3, open2, 'open').imported).toEqual({
      to: runMailbox,
      type: 'escalation'
    })
    const personClosed = importApproval(
      4,
      closedApproval(open2, {
        by: 'person',
        decision: 'allow',
        reason: null,
        reasonDelivered: false
      }),
      'closed'
    )
    expect(personClosed.imported).toBeUndefined()
    expect(db.getMessageById(personClosed.id)).toMatchObject({
      read: 0,
      delivered_at: null
    })

    const open3: WorkerApprovalPayload = { ...open1, approvalId: 'apr_rem_terminal_only' }
    const terminalOnlyClosed = importApproval(
      5,
      closedApproval(open3, {
        by: 'terminal-only',
        decision: null,
        reason: null,
        reasonDelivered: false
      }),
      'closed',
      true
    )
    expect(terminalOnlyClosed.imported).toEqual({ to: runMailbox, type: 'escalation' })
  })
})
