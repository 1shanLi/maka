/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

import {
  cleanup,
  computed,
  keymap,
  List,
  openUrl,
  platform,
  signal,
  Text,
  View,
  type ListRef,
} from 'nsh';
import {
  FONT_SIZES,
  IconButton,
  Menu,
  MenuItem,
  resolveThemeNominalRadius,
  Tooltip,
  useResolvedTheme,
} from '@maka-agent/ui';
import { isHistoryRowExportable } from '../../../shared/messageExportSelectionCore';
import { isValidMessageTimestamp } from '../../../shared/messageTimeCore';
import { previewQuickQaQuote } from '../../../shared/quickQaSelection';
import { BakaWorking } from '../../../shared/ui/BakaWorking';
import { InlineCallout } from '../../../shared/ui/FeedbackKit';
import type { Row } from '../../../shared/ui/history';
import { useHost } from '../../../shared/ui/host';
import { messageDateTime, messageTime } from '../../../shared/ui/localDayClock';
import { tr } from '../../../shared/ui/locale';
import { CompactInputBar, compactTranscriptSize } from '../../../shared/ui/QuickBar';
import {
  compactCopyInset,
  CompactReplyFooter,
  LocalMessageCopy,
} from '../../../shared/ui/CompactReplyFooter';
import { MarkdownBody } from '../../../shared/ui/MarkdownBody';
import {
  createMessageExporter,
  isMessageExportSupported,
  MessageExportButton,
  resolveHistoryExportMessages,
} from '../../../shared/ui/MessageExportMenu';
import { MessageQuotes } from '../../../shared/ui/MessageQuotes';
import { replyMetrics } from '../../../shared/ui/replyDetails';
import { UserMessageBody } from '../../../shared/ui/UserMessageBody';

import type { createQuickQuestion } from './store';

export function QuickReplyRow(props: {
  item: () => Row;
  sessionId: string;
  openLink(target: string): Promise<void>;
}) {
  const host = useHost();
  const theme = () => useResolvedTheme();
  const row = props.item;
  const user = () => row().role === 'user';
  const expanded = signal(false);
  const canExport = () =>
    isMessageExportSupported() && isHistoryRowExportable(row(), { allowAssistant: true });
  const exporter = createMessageExporter((current) =>
    resolveHistoryExportMessages(host, row(), {
      sessionId: props.sessionId,
      ownerKey: row().key,
      through: 0,
      current,
    }),
  );
  const timestamp = computed(() => {
    const value = row().timestamp;
    return isValidMessageTimestamp(value) ? messageTime(value) : '';
  });
  const timestampTooltip = () => {
    const value = row().timestamp;
    return isValidMessageTimestamp(value) ? messageDateTime(value) : undefined;
  };
  return (
    <View style={{ paddingVertical: 6, width: '100%', minWidth: 0 }}>
      <If
        when={user()}
        else={
          <View style={{ width: '100%', minWidth: 0, gap: 6 }}>
            <MarkdownBody
              row={row}
              sourceId={row().key}
              sessionId={props.sessionId}
              userScroll={() => {}}
              openLink={props.openLink}
            />
            <View
              style={{
                flexDirection: 'row',
                alignItems: 'center',
                marginLeft: platform.idiom === 'terminal' ? 0 : compactCopyInset,
              }}
            >
              <CompactReplyFooter
                at={row().timestamp}
                metrics={() => replyMetrics(row())}
                copy={<LocalMessageCopy text={() => row().text} />}
                extra={
                  <If when={canExport()}>
                    <MessageExportButton compact exporter={exporter} />
                  </If>
                }
              />
            </View>
          </View>
        }
      >
        <View style={{ alignItems: 'flex-end', width: '100%', minWidth: 0, gap: 4 }}>
          <View
            style={{
              maxWidth: '88%',
              paddingHorizontal: 12,
              paddingVertical: 8,
              borderRadius: resolveThemeNominalRadius(theme(), 12),
              borderWidth: theme().geometry.lineWidth,
              borderColor: theme().colors.lineSoft,
              backgroundColor: theme().terminal
                ? theme().surfaces.group.background
                : theme().colors.surface,
              gap: 6,
            }}
          >
            <MessageQuotes quotes={() => row().quotes ?? []} />
            <UserMessageBody text={() => row().text} expanded={expanded}>
              <Text
                style={[
                  {
                    color: theme().colors.text,
                    fontSize: FONT_SIZES.body,
                    lineHeight: theme().terminal ? 18 : 22,
                  },
                  { userSelect: 'text' },
                ]}
              >
                {row().text}
              </Text>
            </UserMessageBody>
          </View>
          <View
            style={{
              flexDirection: 'row',
              alignItems: 'center',
              justifyContent: 'flex-end',
              gap: 2,
            }}
          >
            <If when={timestamp()}>
              <Text
                tooltip={<Tooltip content={timestampTooltip()} />}
                style={{
                  color: theme().colors.muted,
                  fontSize: FONT_SIZES.caption,
                  lineHeight: 16,
                  paddingRight: 4,
                }}
              >
                {timestamp()}
              </Text>
            </If>
            <LocalMessageCopy user text={() => row().text} />
            <If when={canExport()}>
              <MessageExportButton compact exporter={exporter} />
            </If>
          </View>
        </View>
      </If>
    </View>
  );
}

export function QuickQuestionPanel(props: {
  question: ReturnType<typeof createQuickQuestion>;
  closeOnBack?: boolean;
  promoting(): boolean;
  promote(): void;
  back(): void;
}) {
  const { question } = props;
  const draft = signal('');
  const menu = signal(false);
  const busy = () => question.running() || props.promoting();
  const back = () => {
    if (menu()) menu.set(false);
    else if (question.running()) question.stop();
    else if (!props.promoting()) props.back();
  };
  cleanup(keymap.bind('escape', back, { when: 'always' }));
  cleanup(keymap.bind('mod+k', () => menu.set(!menu()), { when: 'always' }));
  const submit = () => {
    if (busy()) return;
    const text = draft().trim();
    if (!text) return;
    draft.set('');
    list?.scrollToEnd({ animated: false });
    void question.ask(text, question.thread());
  };
  let list: ListRef | undefined;
  const transcriptSize = compactTranscriptSize();
  const rows = (): Row[] => {
    const thread = question.thread();
    if (!thread) return [];
    const streaming = question.running();
    const lastTurn = thread.turns.length - 1;
    return thread.turns.flatMap((turn, i) =>
      (
        [
          ['user', turn.question],
          ['assistant', turn.answer],
        ] as const
      )
        .filter(([, text]) => text.length > 0)
        .map(([role, text]) => ({
          key: thread.id + '/' + i + '-' + role,
          timestamp: role === 'assistant' ? turn.answeredAt : turn.askedAt,
          role,
          text,
          quotes:
            role === 'user' && turn.quote
              ? (() => {
                  const preview = previewQuickQaQuote(turn.quote.text);
                  return [
                    {
                      text: preview,
                      ...(turn.quote.truncated && !preview.endsWith('…')
                        ? { truncated: true }
                        : {}),
                    },
                  ];
                })()
              : undefined,
          field: 'body',
          prefix: true,
          replyInfo: role === 'assistant' ? turn.replyInfo : undefined,
          closedAt:
            role === 'assistant'
              ? streaming && i === lastTurn && turn.answeredAt === undefined
                ? null
                : turn.answeredAt
              : undefined,
        })),
    );
  };
  const listHeight = () => {
    const current = rows();
    return transcriptSize.height(current.length, (index) => current[index]!.key);
  };
  const placeholder = () =>
    question.thread()?.turns.length ? tr('Ask a follow-up') : tr('Quick question');
  const hasTranscript = () => rows().length > 0 || question.running() || !!question.error();
  return (
    <View style={{ flexShrink: 1, minHeight: 0 }}>
      <CompactInputBar
        label={tr('Quick question')}
        placeholder={placeholder()}
        value={draft()}
        change={(value) => draft.set(value)}
        submit={submit}
        actions={
          <>
            <If when={question.running()}>
              <IconButton label={tr('Stop')} icon="stop" onPress={question.stop} />
            </If>
            <Menu
              open={menu()}
              onOpenChange={({ open }) => menu.set(open)}
              placement="bottom"
              align="end"
              popupStyle={{ width: 224 }}
              trigger={
                <IconButton
                  icon="more"
                  iconSize={16}
                  label={tr('Launcher actions')}
                  tooltip={menu() ? false : tr('Launcher actions')}
                  selected={menu()}
                  style={
                    useResolvedTheme().terminal
                      ? { width: 32, minHeight: 16, height: 16 }
                      : { width: 32, minHeight: 32, height: 32 }
                  }
                />
              }
            >
              <MenuItem
                icon="expand"
                label={tr('Continue as a conversation')}
                disabled={busy() || !question.thread()?.turns.length}
                onSelect={() => {
                  menu.set(false);
                  props.promote();
                }}
              />
              <MenuItem
                icon={props.closeOnBack ? 'close' : 'back'}
                label={props.closeOnBack ? tr('Close') : tr('Back')}
                disabled={busy()}
                onSelect={() => {
                  menu.set(false);
                  props.back();
                }}
              />
            </Menu>
          </>
        }
      />
      <If when={hasTranscript()}>
        <View
          style={{
            flexShrink: 1,
            minHeight: 0,
            borderTopWidth: useResolvedTheme().geometry.lineWidth,
            borderTopColor: useResolvedTheme().colors.lineSoft,
          }}
        >
          <List
            ref={list}
            each={rows()}
            keyExtractor={(row) => row.key}
            alignment="bottom"
            estimatedItemSize={96}
            maintainVisibleContentPosition={{ autoscrollToBottomThreshold: 32 }}
            style={{ height: listHeight(), flexShrink: 1, minHeight: 0 }}
            contentStyle={{ paddingVertical: 16, paddingHorizontal: 16 }}
          >
            {(row) => (
              <View
                onLayout={({ bounds }) => transcriptSize.measure(row().key, bounds.size.height)}
              >
                <QuickReplyRow
                  item={row}
                  sessionId={question.thread()?.id ?? ''}
                  openLink={async (target) => {
                    if (/^https?:\/\//i.test(target)) await openUrl(target);
                  }}
                />
              </View>
            )}
          </List>
          <View style={{ paddingHorizontal: 16 }}>
            <BakaWorking
              active={() => question.running() && !question.thread()?.turns.at(-1)?.answer}
              detail={() => ''}
            />
          </View>
          <If when={!!question.error()}>
            <View style={{ paddingHorizontal: 16, paddingVertical: 8 }}>
              <InlineCallout
                tone={
                  question.error() === tr('Continue in the main window to keep chatting.')
                    ? 'warning'
                    : 'danger'
                }
                message={question.error()}
              />
            </View>
          </If>
        </View>
      </If>
    </View>
  );
}
