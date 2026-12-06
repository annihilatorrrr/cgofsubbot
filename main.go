package main

import (
	"context"
	"fmt"
	"html"
	"log"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/PaulSonOfLars/gotgbot/v2"
	"github.com/PaulSonOfLars/gotgbot/v2/ext"
	"github.com/PaulSonOfLars/gotgbot/v2/ext/handlers"
	"github.com/PaulSonOfLars/gotgbot/v2/ext/handlers/filters/callbackquery"
	"github.com/PaulSonOfLars/gotgbot/v2/ext/handlers/filters/message"
	"github.com/redis/go-redis/v9"
)

const (
	botToken             = "8248381500:AAGyLryJeLCQ_57fVxPtdVi4CY9y6alOQJk"
	redisURL             = "redis://default:GQGLB2jhs5Hkct2yMs2njelF@cmx0jbhdn000go7a3j6qahknj:6379"
	ownerID        int64 = 6554431213
	defaultAdminID int64 = 1594433798
	cacheTTL             = 5 * time.Minute
	warnCooldown         = 15 * time.Second
	muteDuration         = 1 * time.Minute
)

type ForceConfig struct {
	ChannelID    int64
	ChannelTitle string
	InviteLink   string
}

type permEntry struct {
	perms gotgbot.ChatPermissions
	exp   int64
}

var (
	db          *redis.Client
	ctxBg       = context.Background()
	activeForce atomic.Pointer[ForceConfig]
	adminSet    atomic.Pointer[map[int64]struct{}]
	istZone     = time.FixedZone("IST", 5*3600+30*60)

	permMu    sync.RWMutex
	permCache = map[int64]permEntry{}

	defaultPerms = gotgbot.ChatPermissions{
		CanSendMessages:       true,
		CanSendAudios:         true,
		CanSendDocuments:      true,
		CanSendPhotos:         true,
		CanSendVideos:         true,
		CanSendVideoNotes:     true,
		CanSendVoiceNotes:     true,
		CanSendPolls:          true,
		CanSendOtherMessages:  true,
		CanAddWebPagePreviews: true,
		CanInviteUsers:        true,
	}
)

func loadConfig() {
	res, err := db.HGetAll(ctxBg, "config").Result()
	if err != nil || len(res) == 0 {
		return
	}
	chID, err := strconv.ParseInt(res["id"], 10, 64)
	if err != nil || chID == 0 {
		return
	}
	activeForce.Store(&ForceConfig{
		ChannelID:    chID,
		ChannelTitle: res["title"],
		InviteLink:   res["link"],
	})
}

func loadAdmins() {
	members, err := db.SMembers(ctxBg, "admins").Result()
	if err != nil {
		return
	}
	m := make(map[int64]struct{}, len(members))
	for _, s := range members {
		if id, err := strconv.ParseInt(s, 10, 64); err == nil {
			m[id] = struct{}{}
		}
	}
	adminSet.Store(&m)
}

func isAuthorized(userID int64) bool {
	if userID == ownerID {
		return true
	}
	if m := adminSet.Load(); m != nil {
		_, ok := (*m)[userID]
		return ok
	}
	return false
}

func isSystemOrChannel(msg *gotgbot.Message) bool {
	if msg.From == nil || msg.From.IsBot || msg.SenderChat != nil || msg.IsAutomaticForward {
		return true
	}
	switch msg.From.Id {
	case 777000, 1087968824, 136817688:
		return true
	}
	return msg.NewChatMembers != nil || msg.LeftChatMember != nil ||
		msg.NewChatTitle != "" || len(msg.NewChatPhoto) > 0 ||
		msg.DeleteChatPhoto || msg.GroupChatCreated ||
		msg.SupergroupChatCreated || msg.ChannelChatCreated ||
		msg.MessageAutoDeleteTimerChanged != nil || msg.PinnedMessage != nil ||
		msg.VideoChatStarted != nil || msg.VideoChatEnded != nil ||
		msg.VideoChatScheduled != nil || msg.VideoChatParticipantsInvited != nil
}

func fetchGroupAdmin(b *gotgbot.Bot, chatID, userID int64, key string) bool {
	member, err := b.GetChatMember(chatID, userID, nil)
	if err != nil {
		return false
	}
	status := member.GetStatus()
	ok := status == "administrator" || status == "creator"
	val := "0"
	if ok {
		val = "1"
	}
	_ = db.Set(ctxBg, key, val, cacheTTL).Err()
	return ok
}

func getGroupPerms(b *gotgbot.Bot, groupID int64) gotgbot.ChatPermissions {
	now := time.Now().Unix()
	permMu.RLock()
	e, ok := permCache[groupID]
	permMu.RUnlock()
	if ok && now < e.exp {
		return e.perms
	}
	perms := defaultPerms
	if chat, err := b.GetChat(groupID, nil); err == nil && chat.Permissions != nil {
		perms = *chat.Permissions
	}
	permMu.Lock()
	permCache[groupID] = permEntry{perms: perms, exp: now + int64(cacheTTL/time.Second)}
	permMu.Unlock()
	return perms
}

func isMemberStatus(member gotgbot.ChatMember) bool {
	switch m := member.(type) {
	case gotgbot.ChatMemberMember, gotgbot.ChatMemberAdministrator, gotgbot.ChatMemberOwner:
		return true
	case gotgbot.ChatMemberRestricted:
		return m.IsMember
	default:
		return false
	}
}

func verifyBotAdmin(b *gotgbot.Bot, channelID int64) (string, bool) {
	chat, err := b.GetChat(channelID, nil)
	if err != nil {
		return "", false
	}
	member, err := b.GetChatMember(channelID, b.Id, nil)
	if err != nil {
		return chat.Title, false
	}
	status := member.GetStatus()
	return chat.Title, status == "administrator" || status == "creator"
}

func checkSubscription(b *gotgbot.Bot, channelID, userID int64, bypassCache bool) bool {
	subKey := fmt.Sprintf("sub:%d:%d", channelID, userID)
	reqsKey := fmt.Sprintf("reqs:%d", channelID)
	pipe := db.Pipeline()
	var subCmd *redis.StringCmd
	if !bypassCache {
		subCmd = pipe.Get(ctxBg, subKey)
	}
	reqCmd := pipe.SIsMember(ctxBg, reqsKey, userID)
	_, _ = pipe.Exec(ctxBg)
	if subCmd != nil && subCmd.Val() == "1" {
		return true
	}
	if reqCmd.Val() {
		_ = db.Set(ctxBg, subKey, "1", cacheTTL).Err()
		return true
	}
	member, err := b.GetChatMember(channelID, userID, nil)
	if err != nil {
		return true
	}
	if isMemberStatus(member) {
		_ = db.Set(ctxBg, subKey, "1", cacheTTL).Err()
		return true
	}
	return false
}

func muteAndPrompt(b *gotgbot.Bot, chatID int64, user *gotgbot.User, cfg *ForceConfig) {
	warnKey := fmt.Sprintf("warn:%d:%d", chatID, user.Id)
	if ok, _ := db.SetNX(ctxBg, warnKey, "1", warnCooldown).Result(); !ok {
		return
	}
	until := time.Now().In(istZone).Add(muteDuration)
	_, restrictErr := b.RestrictChatMember(chatID, user.Id, gotgbot.ChatPermissions{}, &gotgbot.RestrictChatMemberOpts{
		UntilDate: until.Unix(),
	})
	if restrictErr == nil {
		mutedKey := fmt.Sprintf("muted:%d", user.Id)
		pipe := db.Pipeline()
		pipe.SAdd(ctxBg, mutedKey, chatID)
		pipe.Expire(ctxBg, mutedKey, 2*muteDuration)
		_, _ = pipe.Exec(ctxBg)
	}
	mention := fmt.Sprintf(`<a href="tg://user?id=%d">%s</a>`, user.Id, html.EscapeString(user.FirstName))
	chanLink := fmt.Sprintf(`<a href="%s">our channel</a>`, html.EscapeString(cfg.InviteLink))
	var text string
	if restrictErr == nil {
		text = fmt.Sprintf(
			"%s [<code>%d</code>] to be accepted in the group, please subscribe to %s. Once joined, click the button below.\n\nAction: Muted 🔇 until <b>%s</b>.",
			mention, user.Id, chanLink, until.Format("02/01/2006 15:04:05"),
		)
	} else {
		text = fmt.Sprintf(
			"%s [<code>%d</code>] to be accepted in the group, please subscribe to %s. Once joined, click the button below.",
			mention, user.Id, chanLink,
		)
	}
	sent, err := b.SendMessage(chatID, text, &gotgbot.SendMessageOpts{
		ParseMode:          "HTML",
		LinkPreviewOptions: &gotgbot.LinkPreviewOptions{IsDisabled: true},
		ReplyMarkup: gotgbot.InlineKeyboardMarkup{
			InlineKeyboard: [][]gotgbot.InlineKeyboardButton{
				{{Text: "📣 Subscribe to channel", Url: cfg.InviteLink}},
				{{Text: "✅ OK | I subscribed", CallbackData: fmt.Sprintf("chk:%d", user.Id)}},
			},
		},
	})
	if err == nil && sent != nil {
		if restrictErr == nil {
			msgVal := fmt.Sprintf("%d|%s", sent.MessageId, user.FirstName)
			_ = db.Set(ctxBg, fmt.Sprintf("msg:%d:%d", user.Id, chatID), msgVal, 2*muteDuration).Err()
			uid := user.Id
			time.AfterFunc(muteDuration, func() {
				if removed, err := db.SRem(ctxBg, fmt.Sprintf("muted:%d", uid), chatID).Result(); err == nil && removed > 0 {
					unmuteUser(b, chatID, uid, "Unmuted automatically after 1 minute.")
				}
			})
		} else {
			mID := sent.MessageId
			time.AfterFunc(warnCooldown, func() {
				_, _ = b.DeleteMessage(chatID, mID, nil)
			})
		}
	}
}

func unmuteUser(b *gotgbot.Bot, groupID, userID int64, reason string) {
	_, _ = b.RestrictChatMember(groupID, userID, getGroupPerms(b, groupID), nil)

	msgKey := fmt.Sprintf("msg:%d:%d", userID, groupID)
	pipe := db.Pipeline()
	getCmd := pipe.Get(ctxBg, msgKey)
	pipe.Del(ctxBg, msgKey, fmt.Sprintf("warn:%d:%d", groupID, userID))
	_, _ = pipe.Exec(ctxBg)

	msgData, err := getCmd.Result()
	if err != nil {
		return
	}
	parts := strings.SplitN(msgData, "|", 2)
	msgID, err := strconv.ParseInt(parts[0], 10, 64)
	if err != nil || msgID <= 0 {
		return
	}
	firstName := "User"
	if len(parts) == 2 && parts[1] != "" {
		firstName = parts[1]
	}
	mention := fmt.Sprintf(`<a href="tg://user?id=%d">%s</a>`, userID, html.EscapeString(firstName))
	editedText := fmt.Sprintf("✅ %s [<code>%d</code>] — %s", mention, userID, html.EscapeString(reason))
	_, _, _ = b.EditMessageText(&gotgbot.EditMessageTextOpts{
		ChatId:             groupID,
		MessageId:          msgID,
		Text:               editedText,
		ParseMode:          "HTML",
		LinkPreviewOptions: &gotgbot.LinkPreviewOptions{IsDisabled: true},
		ReplyMarkup:        gotgbot.InlineKeyboardMarkup{InlineKeyboard: [][]gotgbot.InlineKeyboardButton{}},
	})
}

func onCheckCallback(b *gotgbot.Bot, ctx *ext.Context) error {
	cb := ctx.CallbackQuery
	if cb == nil || cb.Message == nil {
		return ext.EndGroups
	}
	targetID, err := strconv.ParseInt(strings.TrimPrefix(cb.Data, "chk:"), 10, 64)
	if err != nil {
		_, _ = cb.Answer(b, nil)
		return ext.EndGroups
	}
	if cb.From.Id != targetID && !isAuthorized(cb.From.Id) {
		_, _ = cb.Answer(b, &gotgbot.AnswerCallbackQueryOpts{
			Text:      "⚠️ This button is only for the muted user.",
			ShowAlert: true,
		})
		return ext.EndGroups
	}
	cfg := activeForce.Load()
	if cfg != nil && !checkSubscription(b, cfg.ChannelID, targetID, true) {
		_, _ = cb.Answer(b, &gotgbot.AnswerCallbackQueryOpts{
			Text:      "❌ You have not subscribed to the channel yet! Please join first.",
			ShowAlert: true,
		})
		return ext.EndGroups
	}
	chatID := cb.Message.GetChat().Id
	_ = db.SRem(ctxBg, fmt.Sprintf("muted:%d", targetID), chatID).Err()
	unmuteUser(b, chatID, targetID, "Subscription verified! Unmuted.")
	_, _ = cb.Answer(b, &gotgbot.AnswerCallbackQueryOpts{
		Text: "✅ Verified! You have been unmuted.",
	})
	return ext.EndGroups
}

func onChatJoinRequest(b *gotgbot.Bot, ctx *ext.Context) error {
	upd := ctx.ChatJoinRequest
	if upd == nil {
		return ext.EndGroups
	}
	cfg := activeForce.Load()
	if cfg == nil || upd.Chat.Id != cfg.ChannelID {
		return ext.EndGroups
	}
	userID := upd.From.Id
	if upd.From.IsBot || isAuthorized(userID) {
		return ext.EndGroups
	}
	mutedKey := fmt.Sprintf("muted:%d", userID)
	pipe := db.Pipeline()
	pipe.SAdd(ctxBg, fmt.Sprintf("reqs:%d", cfg.ChannelID), userID)
	pipe.Set(ctxBg, fmt.Sprintf("sub:%d:%d", cfg.ChannelID, userID), "1", cacheTTL)
	groupsCmd := pipe.SMembers(ctxBg, mutedKey)
	pipe.Del(ctxBg, mutedKey)
	_, _ = pipe.Exec(ctxBg)
	if groups, err := groupsCmd.Result(); err == nil {
		for _, gStr := range groups {
			if gID, err := strconv.ParseInt(gStr, 10, 64); err == nil {
				unmuteUser(b, gID, userID, "Join request received! Unmuted.")
			}
		}
	}
	return ext.EndGroups
}

func onChatMember(b *gotgbot.Bot, ctx *ext.Context) error {
	upd := ctx.ChatMember
	if upd == nil {
		return ext.EndGroups
	}
	cfg := activeForce.Load()
	if cfg == nil {
		return ext.EndGroups
	}
	user := upd.NewChatMember.GetUser()
	if user.IsBot {
		return ext.EndGroups
	}
	if upd.Chat.Id == cfg.ChannelID {
		wasMember := isMemberStatus(upd.OldChatMember)
		nowMember := isMemberStatus(upd.NewChatMember)
		newStatus := upd.NewChatMember.GetStatus()
		reqsKey := fmt.Sprintf("reqs:%d", cfg.ChannelID)
		subKey := fmt.Sprintf("sub:%d:%d", cfg.ChannelID, user.Id)
		if !wasMember && nowMember {
			mutedKey := fmt.Sprintf("muted:%d", user.Id)
			pipe := db.Pipeline()
			pipe.SRem(ctxBg, reqsKey, user.Id)
			pipe.Set(ctxBg, subKey, "1", cacheTTL)
			groupsCmd := pipe.SMembers(ctxBg, mutedKey)
			pipe.Del(ctxBg, mutedKey)
			_, _ = pipe.Exec(ctxBg)
			if groups, err := groupsCmd.Result(); err == nil && len(groups) > 0 {
				for _, gStr := range groups {
					if gID, err := strconv.ParseInt(gStr, 10, 64); err == nil {
						unmuteUser(b, gID, user.Id, "Subscription verified! Unmuted.")
					}
				}
			}
		} else if wasMember || newStatus == "kicked" || newStatus == "left" {
			pipe := db.Pipeline()
			pipe.Del(ctxBg, subKey)
			pipe.SRem(ctxBg, reqsKey, user.Id)
			_, _ = pipe.Exec(ctxBg)
		}
		return ext.EndGroups
	}
	if upd.Chat.Type == "group" || upd.Chat.Type == "supergroup" {
		_ = db.Del(ctxBg, fmt.Sprintf("gadmin:%d:%d", upd.Chat.Id, user.Id)).Err()
	}
	return ext.EndGroups
}

func enforceGroupSub(b *gotgbot.Bot, ctx *ext.Context) error {
	msg := ctx.EffectiveMessage
	chat := msg.Chat
	if chat.Type != "supergroup" {
		return ext.EndGroups
	}
	if isSystemOrChannel(msg) || isAuthorized(msg.From.Id) {
		if msg.Chat.Id == -1001733513205 {
			fmt.Printf("%+v\n", msg)
		}
		return ext.EndGroups
	}
	if msg.Chat.Id == -1001733513205 {
		fmt.Printf("%+v\n", msg)
	}
	cfg := activeForce.Load()
	if cfg == nil {
		return ext.EndGroups
	}
	uid := msg.From.Id
	gadminKey := fmt.Sprintf("gadmin:%d:%d", chat.Id, uid)
	subKey := fmt.Sprintf("sub:%d:%d", cfg.ChannelID, uid)
	reqsKey := fmt.Sprintf("reqs:%d", cfg.ChannelID)
	pipe := db.Pipeline()
	gadminCmd := pipe.Get(ctxBg, gadminKey)
	subCmd := pipe.Get(ctxBg, subKey)
	reqCmd := pipe.SIsMember(ctxBg, reqsKey, uid)
	_, _ = pipe.Exec(ctxBg)
	if gadminCmd.Val() == "1" {
		return ext.EndGroups
	}
	gadminKnown := gadminCmd.Err() == nil
	if subCmd.Val() == "1" {
		return ext.EndGroups
	}
	if reqCmd.Val() {
		_ = db.Set(ctxBg, subKey, "1", cacheTTL).Err()
		return ext.EndGroups
	}
	if subCmd.Val() == "0" {
		_, _ = msg.Delete(b, nil)
		return ext.EndGroups
	}
	if !gadminKnown && fetchGroupAdmin(b, chat.Id, uid, gadminKey) {
		return ext.EndGroups
	}
	member, err := b.GetChatMember(cfg.ChannelID, uid, nil)
	if err != nil {
		return ext.EndGroups
	}
	if isMemberStatus(member) {
		_ = db.Set(ctxBg, subKey, "1", cacheTTL).Err()
		return ext.EndGroups
	}
	_ = db.Set(ctxBg, subKey, "0", warnCooldown).Err()
	_, _ = msg.Delete(b, nil)
	muteAndPrompt(b, chat.Id, msg.From, cfg)
	return ext.EndGroups
}

func startCmd(b *gotgbot.Bot, ctx *ext.Context) error {
	msg := ctx.EffectiveMessage
	if msg == nil {
		return ext.EndGroups
	}
	if msg.From == nil || !isAuthorized(msg.From.Id) {
		if cfg := activeForce.Load(); cfg != nil && cfg.InviteLink != "" {
			_, _ = msg.Reply(b, "🛡️ You must join our required channel to participate in protected groups.", &gotgbot.SendMessageOpts{
				ReplyMarkup: gotgbot.InlineKeyboardMarkup{
					InlineKeyboard: [][]gotgbot.InlineKeyboardButton{
						{{Text: "📢 Join Channel", Url: cfg.InviteLink}},
					},
				},
			})
			return ext.EndGroups
		}
		_, _ = msg.Reply(b, "I'm alive!", nil)
		return ext.EndGroups
	}
	text := "👮 Force Subscribe Bot - Admin Panel\n\n" +
		"Available Commands:\n" +
		"- /setforce <channel_id> <link> - Change required channel & invite link\n" +
		"- /getforce - View current channel & link\n" +
		"- /admins - View admins list"

	_, _ = msg.Reply(b, text, nil)
	return ext.EndGroups
}

func setForceCmd(b *gotgbot.Bot, ctx *ext.Context) error {
	msg := ctx.EffectiveMessage
	if msg == nil {
		return ext.EndGroups
	}
	if msg.From == nil || !isAuthorized(msg.From.Id) {
		_, _ = msg.Reply(b, "❌ Access Denied: Only the Bot Owner and authorized Admins can change force subscribe settings.", nil)
		return ext.EndGroups
	}
	args := ctx.Args()
	if len(args) != 3 {
		_, _ = msg.Reply(b, "⚠️ Invalid Command Format!\n\nUsage:\n/setforce <channel_id> <link>\n\nExample:\n/setforce -1002350110254 https://t.me/+Jk1KBXbFRI81ZjJl", nil)
		return ext.EndGroups
	}
	channelID, err := strconv.ParseInt(args[1], 10, 64)
	link := args[2]
	if err != nil || channelID >= 0 || (!strings.HasPrefix(link, "https://") && !strings.HasPrefix(link, "http://")) {
		_, _ = msg.Reply(b, "⚠️ Invalid Command Format!\n\nUsage:\n/setforce <channel_id> <link>\n\nExample:\n/setforce -1002350110254 https://t.me/+Jk1KBXbFRI81ZjJl", nil)
		return ext.EndGroups
	}
	title, isAdmin := verifyBotAdmin(b, channelID)
	if title == "" {
		_, _ = msg.Reply(b, "❌ Error: Unable to access channel. Make sure the channel ID is valid and the bot is added to it.", nil)
		return ext.EndGroups
	}
	if !isAdmin {
		_, _ = msg.Reply(b, fmt.Sprintf("⚠️ Bot is not an administrator in %s (%d). Promote the bot first.", title, channelID), nil)
		return ext.EndGroups
	}
	oldCfg := activeForce.Load()
	if err = db.HSet(ctxBg, "config", map[string]any{
		"id":    channelID,
		"title": title,
		"link":  link,
	}).Err(); err != nil {
		_, _ = msg.Reply(b, "❌ Database error while saving settings.", nil)
		return ext.EndGroups
	}
	if oldCfg != nil && oldCfg.ChannelID != channelID {
		_ = db.Del(ctxBg, fmt.Sprintf("reqs:%d", oldCfg.ChannelID)).Err()
	}
	activeForce.Store(&ForceConfig{
		ChannelID:    channelID,
		ChannelTitle: title,
		InviteLink:   link,
	})
	reply := fmt.Sprintf(
		"✅ Force Subscribe Settings Updated!\n\n"+
			"📢 Channel: %s (%d)\n"+
			"🔗 Subscribe Link: %s\n"+
			"🛡️ Bot Admin Status: Verified Administrator ✅\n\n"+
			"All new messages in protected groups will now require membership in this channel.",
		title, channelID, link,
	)
	_, _ = msg.Reply(b, reply, &gotgbot.SendMessageOpts{
		LinkPreviewOptions: &gotgbot.LinkPreviewOptions{IsDisabled: true},
	})
	return ext.EndGroups
}

func getForceCmd(b *gotgbot.Bot, ctx *ext.Context) error {
	msg := ctx.EffectiveMessage
	if msg == nil {
		return ext.EndGroups
	}
	if msg.From == nil || !isAuthorized(msg.From.Id) {
		_, _ = msg.Reply(b, "❌ Access Denied: Only the Bot Owner and authorized Admins can view force subscribe settings.", nil)
		return ext.EndGroups
	}
	cfg := activeForce.Load()
	if cfg == nil {
		_, _ = msg.Reply(b, "ℹ️ No Force Subscribe channel is currently configured.\nUse /setforce <channel_id> <link> to set one.", nil)
		return ext.EndGroups
	}
	liveTitle, isAdmin := verifyBotAdmin(b, cfg.ChannelID)
	if liveTitle != "" && liveTitle != cfg.ChannelTitle {
		cfg = &ForceConfig{
			ChannelID:    cfg.ChannelID,
			ChannelTitle: liveTitle,
			InviteLink:   cfg.InviteLink,
		}
		activeForce.Store(cfg)
		_ = db.HSet(ctxBg, "config", "title", liveTitle).Err()
	}
	statusText := "Verified Administrator ✅"
	if !isAdmin {
		statusText = "Not Administrator ⚠️"
	}
	reply := fmt.Sprintf(
		"📢 Current Force Subscribe Settings:\n\n"+
			"- Required Channel: %s %d\n"+
			"- Subscribe Link: %s\n"+
			"- Bot Channel Status: %s",
		cfg.ChannelTitle, cfg.ChannelID, cfg.InviteLink, statusText,
	)
	_, _ = msg.Reply(b, reply, &gotgbot.SendMessageOpts{
		LinkPreviewOptions: &gotgbot.LinkPreviewOptions{IsDisabled: true},
	})
	return ext.EndGroups
}

func adminsCmd(b *gotgbot.Bot, ctx *ext.Context) error {
	msg := ctx.EffectiveMessage
	if msg == nil {
		return ext.EndGroups
	}
	if msg.From == nil || !isAuthorized(msg.From.Id) {
		_, _ = msg.Reply(b, "❌ Access Denied: Only the Bot Owner and authorized Admins can view the admins list.", nil)
		return ext.EndGroups
	}
	members, err := db.SMembers(ctxBg, "admins").Result()
	if err != nil {
		_, _ = msg.Reply(b, "❌ Failed to fetch admins from database.", nil)
		return ext.EndGroups
	}
	var sb strings.Builder
	_, _ = fmt.Fprintf(&sb, "👑 Bot Owner:\n- %d\n\n👮 Bot Admins (%d):", ownerID, len(members))
	for i, idStr := range members {
		id, err := strconv.ParseInt(idStr, 10, 64)
		if err != nil {
			continue
		}
		name := "Admin"
		if chat, err := b.GetChat(id, nil); err == nil {
			if fullName := strings.TrimSpace(chat.FirstName + " " + chat.LastName); fullName != "" {
				name = fullName
			} else if chat.Username != "" {
				name = "@" + chat.Username
			}
		}
		_, _ = fmt.Fprintf(&sb, "\n%d. %s (%d)", i+1, name, id)
	}
	_, _ = msg.Reply(b, sb.String(), nil)
	return ext.EndGroups
}

func addAdminCmd(b *gotgbot.Bot, ctx *ext.Context) error {
	msg := ctx.EffectiveMessage
	if msg == nil {
		return ext.EndGroups
	}
	if msg.From == nil || msg.From.Id != ownerID {
		_, _ = msg.Reply(b, "❌ Access Denied: Only the Bot Owner can add admins.", nil)
		return ext.EndGroups
	}
	args := ctx.Args()
	if len(args) != 2 {
		_, _ = msg.Reply(b, "Usage: /addadmin <user_id>", nil)
		return ext.EndGroups
	}
	targetID, err := strconv.ParseInt(args[1], 10, 64)
	if err != nil {
		_, _ = msg.Reply(b, "⚠️ Invalid user ID.", nil)
		return ext.EndGroups
	}
	_ = db.SAdd(ctxBg, "admins", targetID).Err()
	loadAdmins()
	_, _ = msg.Reply(b, fmt.Sprintf("✅ Added %d to Bot Admins.", targetID), nil)
	return ext.EndGroups
}

func delAdminCmd(b *gotgbot.Bot, ctx *ext.Context) error {
	msg := ctx.EffectiveMessage
	if msg == nil {
		return ext.EndGroups
	}
	if msg.From == nil || msg.From.Id != ownerID {
		_, _ = msg.Reply(b, "❌ Access Denied: Only the Bot Owner can remove admins.", nil)
		return ext.EndGroups
	}
	args := ctx.Args()
	if len(args) != 2 {
		_, _ = msg.Reply(b, "Usage: /deladmin <user_id>", nil)
		return ext.EndGroups
	}
	targetID, err := strconv.ParseInt(args[1], 10, 64)
	if err != nil {
		_, _ = msg.Reply(b, "⚠️ Invalid user ID.", nil)
		return ext.EndGroups
	}
	_ = db.SRem(ctxBg, "admins", targetID).Err()
	loadAdmins()
	_, _ = msg.Reply(b, fmt.Sprintf("✅ Removed %d from Bot Admins.", targetID), nil)
	return ext.EndGroups
}

func callRestarter() {
	self, err := os.Executable()
	if err != nil {
		log.Println(err.Error())
		return
	}
	_ = syscall.Exec(self, os.Args, os.Environ())
}

func restartCmd(b *gotgbot.Bot, ctx *ext.Context) error {
	msg := ctx.EffectiveMessage
	if msg == nil {
		return ext.EndGroups
	}
	if msg.From == nil || !isAuthorized(msg.From.Id) {
		_, _ = msg.Reply(b, "❌ Access Denied.", nil)
		return ext.EndGroups
	}
	_, _ = msg.Reply(b, "Restarting ...", nil)
	callRestarter()
	return ext.EndGroups
}

func main() {
	opt, err := redis.ParseURL(redisURL)
	if err != nil {
		log.Fatal(err.Error())
	}
	db = redis.NewClient(opt)
	if err = db.Ping(ctxBg).Err(); err != nil {
		log.Fatal(err.Error())
	}
	defer func() { _ = db.Close() }()
	if exists, _ := db.Exists(ctxBg, "admins").Result(); exists == 0 {
		_ = db.SAdd(ctxBg, "admins", defaultAdminID).Err()
	}
	loadAdmins()
	loadConfig()
	b, err := gotgbot.NewBot(botToken, nil)
	if err != nil {
		log.Fatalln(err.Error())
	}
	dispatcher := ext.NewDispatcher(&ext.DispatcherOpts{
		Error: func(b *gotgbot.Bot, ctx *ext.Context, err error) ext.DispatcherAction {
			log.Println("update error:", err.Error())
			return ext.DispatcherActionNoop
		},
		MaxRoutines: -1,
	})
	dispatcher.AddHandler(handlers.NewCallback(callbackquery.Prefix("chk:"), onCheckCallback))
	dispatcher.AddHandler(handlers.NewChatJoinRequest(nil, onChatJoinRequest))
	dispatcher.AddHandler(handlers.NewChatMember(nil, onChatMember))
	dispatcher.AddHandler(handlers.NewCommand("start", startCmd))
	dispatcher.AddHandler(handlers.NewCommand("setforce", setForceCmd))
	dispatcher.AddHandler(handlers.NewCommand("getforce", getForceCmd))
	dispatcher.AddHandler(handlers.NewCommand("admins", adminsCmd))
	dispatcher.AddHandler(handlers.NewCommand("addadmin", addAdminCmd))
	dispatcher.AddHandler(handlers.NewCommand("deladmin", delAdminCmd))
	dispatcher.AddHandler(handlers.NewCommand("restart", restartCmd))
	dispatcher.AddHandler(handlers.NewMessage(message.All, enforceGroupSub))
	updater := ext.NewUpdater(dispatcher, nil)
	if err = updater.StartPolling(b, &ext.PollingOpts{
		DropPendingUpdates:    true,
		EnableWebhookDeletion: true,
		GetUpdatesOpts: &gotgbot.GetUpdatesOpts{
			Timeout: 9,
			RequestOpts: &gotgbot.RequestOpts{
				Timeout: 10 * time.Second,
			},
			AllowedUpdates: []string{"message", "callback_query", "chat_member", "chat_join_request"},
		},
	}); err != nil {
		log.Fatalln(err.Error())
	}
	log.Println(b.User.FirstName, "has been started!")
	updater.Idle()
}
