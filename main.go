package main

import (
	"context"
	"fmt"
	"html"
	"log"
	"maps"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/PaulSonOfLars/gotgbot/v2"
	"github.com/PaulSonOfLars/gotgbot/v2/ext"
	"github.com/PaulSonOfLars/gotgbot/v2/ext/handlers"
	"github.com/PaulSonOfLars/gotgbot/v2/ext/handlers/filters/message"
	"github.com/redis/go-redis/v9"
)

const (
	botToken             = "8248381500:AAGyLryJeLCQ_57fVxPtdVi4CY9y6alOQJk"
	redisURL             = "redis://default:GQGLB2jhs5Hkct2yMs2njelF@cmx0jbhdn000go7a3j6qahknj:6379"
	ownerID        int64 = 6554431213
	defaultAdminID int64 = 1594433798
	cacheTTL             = 45 * time.Second
	warnCooldown         = 15 * time.Second
)

type ForceConfig struct {
	GroupID      int64
	ChannelID    int64
	ChannelTitle string
	InviteLink   string
}

var (
	db           *redis.Client
	ctxBg        = context.Background()
	forceConfigs atomic.Pointer[map[int64]*ForceConfig]
)

func loadConfigs() {
	m := make(map[int64]*ForceConfig)
	res, err := db.HGetAll(ctxBg, "cfgs").Result()
	if err == nil {
		for gStr, val := range res {
			gID, err := strconv.ParseInt(gStr, 10, 64)
			if err != nil || gID == 0 {
				continue
			}
			parts := strings.SplitN(val, "|", 3)
			if len(parts) != 3 {
				continue
			}
			chID, err := strconv.ParseInt(parts[0], 10, 64)
			if err != nil || chID == 0 {
				continue
			}
			m[gID] = &ForceConfig{
				GroupID:      gID,
				ChannelID:    chID,
				InviteLink:   parts[1],
				ChannelTitle: parts[2],
			}
		}
	}
	forceConfigs.Store(&m)
}

func getGroupConfig(groupID int64) *ForceConfig {
	p := forceConfigs.Load()
	if p == nil {
		return nil
	}
	return (*p)[groupID]
}

func hasChannel(channelID int64) bool {
	p := forceConfigs.Load()
	if p == nil {
		return false
	}
	for _, cfg := range *p {
		if cfg.ChannelID == channelID {
			return true
		}
	}
	return false
}

func setGroupConfig(cfg *ForceConfig) {
	for {
		oldPtr := forceConfigs.Load()
		next := make(map[int64]*ForceConfig)
		if oldPtr != nil {
			maps.Copy(next, *oldPtr)
		}
		next[cfg.GroupID] = cfg
		if forceConfigs.CompareAndSwap(oldPtr, &next) {
			return
		}
	}
}

func deleteGroupConfig(groupID int64) {
	for {
		oldPtr := forceConfigs.Load()
		if oldPtr == nil {
			return
		}
		if _, exists := (*oldPtr)[groupID]; !exists {
			return
		}
		next := make(map[int64]*ForceConfig, len(*oldPtr)-1)
		for k, v := range *oldPtr {
			if k != groupID {
				next[k] = v
			}
		}
		if forceConfigs.CompareAndSwap(oldPtr, &next) {
			return
		}
	}
}

func isAuthorized(userID int64) bool {
	if userID == ownerID {
		return true
	}
	ok, err := db.SIsMember(ctxBg, "admins", userID).Result()
	return err == nil && ok
}

func isGroupAdmin(b *gotgbot.Bot, chatID, userID int64) bool {
	key := fmt.Sprintf("gadmin:%d:%d", chatID, userID)
	if val, err := db.Get(ctxBg, key).Result(); err == nil {
		return val == "1"
	}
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

func verifyBotAdmin(b *gotgbot.Bot, chatID int64) (string, bool) {
	chat, err := b.GetChat(chatID, nil)
	if err != nil {
		return "", false
	}
	member, err := b.GetChatMember(chatID, b.Id, nil)
	if err != nil {
		return chat.Title, false
	}
	status := member.GetStatus()
	return chat.Title, status == "administrator" || status == "creator"
}

func isSubscribed(b *gotgbot.Bot, channelID, userID int64) bool {
	key := fmt.Sprintf("sub:%d:%d", channelID, userID)
	if val, err := db.Get(ctxBg, key).Result(); err == nil {
		return val == "1"
	}
	if exists, err := db.Exists(ctxBg, fmt.Sprintf("req:%d:%d", channelID, userID)).Result(); err == nil && exists > 0 {
		_ = db.Set(ctxBg, key, "1", cacheTTL).Err()
		return true
	}
	member, err := b.GetChatMember(channelID, userID, nil)
	if err != nil {
		return true
	}
	ok := isMemberStatus(member)
	val := "0"
	if ok {
		val = "1"
	}
	_ = db.Set(ctxBg, key, val, cacheTTL).Err()
	return ok
}

func muteAndPrompt(b *gotgbot.Bot, chatID int64, user *gotgbot.User, cfg *ForceConfig) {
	_, restrictErr := b.RestrictChatMember(chatID, user.Id, gotgbot.ChatPermissions{}, nil)
	if restrictErr == nil {
		mutedKey := fmt.Sprintf("muted:%d:%d", cfg.ChannelID, user.Id)
		pipe := db.Pipeline()
		pipe.SAdd(ctxBg, mutedKey, chatID)
		pipe.Expire(ctxBg, mutedKey, 7*24*time.Hour)
		_, _ = pipe.Exec(ctxBg)
	}
	warnKey := fmt.Sprintf("warn:%d:%d", chatID, user.Id)
	if ok, _ := db.SetNX(ctxBg, warnKey, "1", warnCooldown).Result(); ok {
		mention := fmt.Sprintf(`<a href="tg://user?id=%d">%s</a>`, user.Id, html.EscapeString(user.FirstName))
		var text string
		if restrictErr == nil {
			text = fmt.Sprintf("🚫 %s, you have been muted until you join <b>%s</b>.", mention, html.EscapeString(cfg.ChannelTitle))
		} else {
			text = fmt.Sprintf("🚫 %s, you must join <b>%s</b> before sending messages here.", mention, html.EscapeString(cfg.ChannelTitle))
		}
		sent, err := b.SendMessage(chatID, text, &gotgbot.SendMessageOpts{
			ParseMode: "HTML",
			ReplyMarkup: gotgbot.InlineKeyboardMarkup{
				InlineKeyboard: [][]gotgbot.InlineKeyboardButton{
					{{Text: "📢 Join Channel", Url: cfg.InviteLink}},
				},
			},
		})
		if err == nil && sent != nil {
			if restrictErr == nil {
				_ = db.Set(ctxBg, fmt.Sprintf("msg:%d:%d", user.Id, chatID), sent.MessageId, 10*time.Minute).Err()
			} else {
				go func(cID, mID int64) {
					time.Sleep(warnCooldown)
					_, _ = b.DeleteMessage(cID, mID, nil)
				}(chatID, sent.MessageId)
			}
		}
	}
}

func unmuteUser(b *gotgbot.Bot, groupID, userID int64) {
	perms := gotgbot.ChatPermissions{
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
	if chat, err := b.GetChat(groupID, nil); err == nil && chat.Permissions != nil {
		perms = *chat.Permissions
	}
	_, _ = b.RestrictChatMember(groupID, userID, perms, nil)
	msgKey := fmt.Sprintf("msg:%d:%d", userID, groupID)
	pipe := db.Pipeline()
	getCmd := pipe.Get(ctxBg, msgKey)
	pipe.Del(ctxBg, msgKey, fmt.Sprintf("warn:%d:%d", groupID, userID))
	_, _ = pipe.Exec(ctxBg)
	if msgIDStr, err := getCmd.Result(); err == nil {
		if msgID, err := strconv.ParseInt(msgIDStr, 10, 64); err == nil && msgID > 0 {
			_, _ = b.DeleteMessage(groupID, msgID, nil)
		}
	}
}

func unmuteForChannel(b *gotgbot.Bot, channelID, userID int64) {
	mutedKey := fmt.Sprintf("muted:%d:%d", channelID, userID)
	if groups, err := db.SMembers(ctxBg, mutedKey).Result(); err == nil && len(groups) > 0 {
		_ = db.Set(ctxBg, fmt.Sprintf("sub:%d:%d", channelID, userID), "1", cacheTTL).Err()
		for _, gStr := range groups {
			if gID, err := strconv.ParseInt(gStr, 10, 64); err == nil {
				unmuteUser(b, gID, userID)
			}
		}
		_ = db.Del(ctxBg, mutedKey).Err()
	}
}

func onChatJoinRequest(b *gotgbot.Bot, ctx *ext.Context) error {
	upd := ctx.ChatJoinRequest
	if upd == nil || !hasChannel(upd.Chat.Id) {
		return ext.EndGroups
	}
	userID := upd.From.Id
	if upd.From.IsBot || isAuthorized(userID) {
		return ext.EndGroups
	}
	_ = db.Set(ctxBg, fmt.Sprintf("req:%d:%d", upd.Chat.Id, userID), "1", 30*24*time.Hour).Err()
	unmuteForChannel(b, upd.Chat.Id, userID)
	return ext.EndGroups
}

func onChatMember(b *gotgbot.Bot, ctx *ext.Context) error {
	upd := ctx.ChatMember
	if upd == nil {
		return ext.EndGroups
	}
	user := upd.NewChatMember.GetUser()
	if user.IsBot {
		return ext.EndGroups
	}
	chatID := upd.Chat.Id
	if hasChannel(chatID) {
		wasMember := isMemberStatus(upd.OldChatMember)
		nowMember := isMemberStatus(upd.NewChatMember)
		if !wasMember && nowMember {
			_ = db.Del(ctxBg, fmt.Sprintf("req:%d:%d", chatID, user.Id)).Err()
			unmuteForChannel(b, chatID, user.Id)
		} else if wasMember && !nowMember {
			_ = db.Del(ctxBg, fmt.Sprintf("sub:%d:%d", chatID, user.Id), fmt.Sprintf("req:%d:%d", chatID, user.Id)).Err()
		}
		return ext.EndGroups
	}
	if (upd.Chat.Type == "group" || upd.Chat.Type == "supergroup") && getGroupConfig(chatID) != nil {
		_ = db.Del(ctxBg, fmt.Sprintf("gadmin:%d:%d", chatID, user.Id)).Err()
	}
	return ext.EndGroups
}

func enforceGroupSub(b *gotgbot.Bot, ctx *ext.Context) error {
	msg := ctx.EffectiveMessage
	chat := ctx.EffectiveChat
	if msg == nil || chat == nil || (chat.Type != "group" && chat.Type != "supergroup") {
		return ext.EndGroups
	}
	cfg := getGroupConfig(chat.Id)
	if cfg == nil {
		return ext.EndGroups
	}
	if msg.From == nil || msg.From.IsBot || msg.SenderChat != nil || isAuthorized(msg.From.Id) || isGroupAdmin(b, chat.Id, msg.From.Id) {
		return ext.EndGroups
	}
	if isSubscribed(b, cfg.ChannelID, msg.From.Id) {
		return ext.EndGroups
	}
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
		if ctx.EffectiveChat != nil && (ctx.EffectiveChat.Type == "group" || ctx.EffectiveChat.Type == "supergroup") {
			if cfg := getGroupConfig(ctx.EffectiveChat.Id); cfg != nil && cfg.InviteLink != "" {
				_, _ = msg.Reply(b, "🛡️ You must join our required channel to participate in this group.", &gotgbot.SendMessageOpts{
					ReplyMarkup: gotgbot.InlineKeyboardMarkup{
						InlineKeyboard: [][]gotgbot.InlineKeyboardButton{
							{{Text: "📢 Join Channel", Url: cfg.InviteLink}},
						},
					},
				})
				return ext.EndGroups
			}
		}
		_, _ = msg.Reply(b, "I'm alive!", nil)
		return ext.EndGroups
	}
	text := "👮 Force Subscribe Bot - Admin Panel\n\n" +
		"Available Commands:\n" +
		"- /setforce <channel_id> <link> - Set required channel in current group\n" +
		"- /setforce <group_id> <channel_id> <link> - Set required channel for a group\n" +
		"- /getforce [group_id] - View force subscribe settings\n" +
		"- /delforce [group_id] - Remove force subscribe from a group\n" +
		"- /admins - View admins list"

	_, _ = msg.Reply(b, text, nil)
	return ext.EndGroups
}

func setForceCmd(b *gotgbot.Bot, ctx *ext.Context) error {
	msg := ctx.EffectiveMessage
	chat := ctx.EffectiveChat
	if msg == nil || chat == nil {
		return ext.EndGroups
	}
	if msg.From == nil || !isAuthorized(msg.From.Id) {
		_, _ = msg.Reply(b, "❌ Access Denied: Only the Bot Owner and authorized Admins can change force subscribe settings.", nil)
		return ext.EndGroups
	}
	args := ctx.Args()
	var groupID, channelID int64
	var link string
	var err error
	inGroup := chat.Type == "group" || chat.Type == "supergroup"
	if len(args) == 3 && inGroup {
		groupID = chat.Id
		channelID, err = strconv.ParseInt(args[1], 10, 64)
		link = args[2]
	} else if len(args) == 4 {
		groupID, err = strconv.ParseInt(args[1], 10, 64)
		if err == nil {
			channelID, err = strconv.ParseInt(args[2], 10, 64)
		}
		link = args[3]
	} else {
		_, _ = msg.Reply(b, "⚠️ Invalid Command Format!\n\nUsage (in group):\n/setforce <channel_id> <link>\n\nUsage (from PM):\n/setforce <group_id> <channel_id> <link>", nil)
		return ext.EndGroups
	}
	if err != nil || groupID >= 0 || channelID >= 0 || (!strings.HasPrefix(link, "https://") && !strings.HasPrefix(link, "http://")) {
		_, _ = msg.Reply(b, "⚠️ Invalid Command Format!\n\nUsage (in group):\n/setforce <channel_id> <link>\n\nUsage (from PM):\n/setforce <group_id> <channel_id> <link>", nil)
		return ext.EndGroups
	}
	groupTitle, groupAdmin := verifyBotAdmin(b, groupID)
	if groupTitle == "" {
		_, _ = msg.Reply(b, "❌ Error: Unable to access target group. Make sure the group ID is valid and the bot is added to it.", nil)
		return ext.EndGroups
	}
	if !groupAdmin {
		_, _ = msg.Reply(b, fmt.Sprintf("⚠️ Bot is not an administrator in group %s (%d). Promote the bot first.", groupTitle, groupID), nil)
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
	val := fmt.Sprintf("%d|%s|%s", channelID, link, title)
	if err = db.HSet(ctxBg, "cfgs", strconv.FormatInt(groupID, 10), val).Err(); err != nil {
		_, _ = msg.Reply(b, "❌ Database error while saving settings.", nil)
		return ext.EndGroups
	}
	setGroupConfig(&ForceConfig{
		GroupID:      groupID,
		ChannelID:    channelID,
		ChannelTitle: title,
		InviteLink:   link,
	})
	reply := fmt.Sprintf(
		"✅ Force Subscribe Settings Updated!\n\n"+
			"👥 Group: %s (%d)\n"+
			"📢 Channel: %s (%d)\n"+
			"🔗 Subscribe Link: %s\n"+
			"🛡️ Bot Admin Status: Verified Administrator ✅\n\n"+
			"All new messages in this group will now require membership in this channel.",
		groupTitle, groupID, title, channelID, link,
	)
	_, _ = msg.Reply(b, reply, &gotgbot.SendMessageOpts{
		LinkPreviewOptions: &gotgbot.LinkPreviewOptions{IsDisabled: true},
	})
	return ext.EndGroups
}

func getForceCmd(b *gotgbot.Bot, ctx *ext.Context) error {
	msg := ctx.EffectiveMessage
	chat := ctx.EffectiveChat
	if msg == nil || chat == nil {
		return ext.EndGroups
	}
	if msg.From == nil || !isAuthorized(msg.From.Id) {
		_, _ = msg.Reply(b, "❌ Access Denied: Only the Bot Owner and authorized Admins can view force subscribe settings.", nil)
		return ext.EndGroups
	}
	args := ctx.Args()
	var targetGroupID int64
	if len(args) == 2 {
		id, err := strconv.ParseInt(args[1], 10, 64)
		if err != nil || id >= 0 {
			_, _ = msg.Reply(b, "⚠️ Invalid group ID.\nUsage: /getforce [group_id]", nil)
			return ext.EndGroups
		}
		targetGroupID = id
	} else if chat.Type == "group" || chat.Type == "supergroup" {
		targetGroupID = chat.Id
	}
	if targetGroupID == 0 {
		p := forceConfigs.Load()
		if p == nil || len(*p) == 0 {
			_, _ = msg.Reply(b, "ℹ️ No Force Subscribe groups are currently configured.", nil)
			return ext.EndGroups
		}
		var sb strings.Builder
		_, _ = fmt.Fprintf(&sb, "📢 Configured Force Subscribe Groups (%d):\n", len(*p))
		i := 1
		for _, cfg := range *p {
			_, _ = fmt.Fprintf(&sb, "\n%d. Group: %d\n   Channel: %s (%d)\n   Link: %s", i, cfg.GroupID, cfg.ChannelTitle, cfg.ChannelID, cfg.InviteLink)
			i++
		}
		_, _ = msg.Reply(b, sb.String(), &gotgbot.SendMessageOpts{
			LinkPreviewOptions: &gotgbot.LinkPreviewOptions{IsDisabled: true},
		})
		return ext.EndGroups
	}
	cfg := getGroupConfig(targetGroupID)
	if cfg == nil {
		_, _ = msg.Reply(b, "ℹ️ No Force Subscribe channel is configured for this group.", nil)
		return ext.EndGroups
	}
	liveTitle, isAdmin := verifyBotAdmin(b, cfg.ChannelID)
	if liveTitle != "" && liveTitle != cfg.ChannelTitle {
		updated := &ForceConfig{
			GroupID:      cfg.GroupID,
			ChannelID:    cfg.ChannelID,
			ChannelTitle: liveTitle,
			InviteLink:   cfg.InviteLink,
		}
		setGroupConfig(updated)
		cfg = updated
		_ = db.HSet(ctxBg, "cfgs", strconv.FormatInt(cfg.GroupID, 10), fmt.Sprintf("%d|%s|%s", cfg.ChannelID, cfg.InviteLink, liveTitle)).Err()
	}
	statusText := "Verified Administrator ✅"
	if !isAdmin {
		statusText = "Not Administrator ⚠️"
	}
	reply := fmt.Sprintf(
		"📢 Current Force Subscribe Settings:\n\n"+
			"- Target Group: %d\n"+
			"- Required Channel: %s %d\n"+
			"- Subscribe Link: %s\n"+
			"- Bot Channel Status: %s",
		cfg.GroupID, cfg.ChannelTitle, cfg.ChannelID, cfg.InviteLink, statusText,
	)
	_, _ = msg.Reply(b, reply, &gotgbot.SendMessageOpts{
		LinkPreviewOptions: &gotgbot.LinkPreviewOptions{IsDisabled: true},
	})
	return ext.EndGroups
}

func delForceCmd(b *gotgbot.Bot, ctx *ext.Context) error {
	msg := ctx.EffectiveMessage
	chat := ctx.EffectiveChat
	if msg == nil || chat == nil {
		return ext.EndGroups
	}
	if msg.From == nil || !isAuthorized(msg.From.Id) {
		_, _ = msg.Reply(b, "❌ Access Denied: Only the Bot Owner and authorized Admins can change force subscribe settings.", nil)
		return ext.EndGroups
	}
	args := ctx.Args()
	var targetGroupID int64
	if len(args) == 2 {
		id, err := strconv.ParseInt(args[1], 10, 64)
		if err != nil || id >= 0 {
			_, _ = msg.Reply(b, "⚠️ Invalid group ID.\nUsage: /delforce [group_id]", nil)
			return ext.EndGroups
		}
		targetGroupID = id
	} else if chat.Type == "group" || chat.Type == "supergroup" {
		targetGroupID = chat.Id
	} else {
		_, _ = msg.Reply(b, "Usage: /delforce <group_id>", nil)
		return ext.EndGroups
	}
	if getGroupConfig(targetGroupID) == nil {
		_, _ = msg.Reply(b, "ℹ️ Force Subscribe is not enabled for this group.", nil)
		return ext.EndGroups
	}
	_ = db.HDel(ctxBg, "cfgs", strconv.FormatInt(targetGroupID, 10)).Err()
	deleteGroupConfig(targetGroupID)
	_, _ = msg.Reply(b, fmt.Sprintf("✅ Force Subscribe disabled for group %d.", targetGroupID), nil)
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
	opt.PoolSize = 10
	opt.MinIdleConns = 2
	db = redis.NewClient(opt)
	if err = db.Ping(ctxBg).Err(); err != nil {
		log.Fatal(err.Error())
	}
	defer func() { _ = db.Close() }()
	if exists, _ := db.Exists(ctxBg, "admins").Result(); exists == 0 {
		_ = db.SAdd(ctxBg, "admins", defaultAdminID).Err()
	}
	loadConfigs()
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
	dispatcher.AddHandler(handlers.NewChatJoinRequest(nil, onChatJoinRequest))
	dispatcher.AddHandler(handlers.NewChatMember(nil, onChatMember))
	dispatcher.AddHandler(handlers.NewCommand("start", startCmd))
	dispatcher.AddHandler(handlers.NewCommand("setforce", setForceCmd))
	dispatcher.AddHandler(handlers.NewCommand("getforce", getForceCmd))
	dispatcher.AddHandler(handlers.NewCommand("delforce", delForceCmd))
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
			AllowedUpdates: []string{"message", "chat_member", "chat_join_request"},
		},
	}); err != nil {
		log.Fatalln(err.Error())
	}
	log.Println(b.User.FirstName, "has been started!")
	updater.Idle()
}
