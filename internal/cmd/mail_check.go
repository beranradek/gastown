package cmd

import (
	"encoding/json"
	"fmt"
	"os"
	"strings"

	"github.com/spf13/cobra"
	"github.com/steveyegge/gastown/internal/mail"
	"github.com/steveyegge/gastown/internal/style"
)

// filterMessagesByFrom filters messages to only those from the given sender.
// The fromFilter is a case-insensitive substring match against the From field.
func filterMessagesByFrom(messages []*mail.Message, fromFilter string) []*mail.Message {
	if fromFilter == "" {
		return messages
	}
	fromLower := strings.ToLower(fromFilter)
	var filtered []*mail.Message
	for _, msg := range messages {
		if strings.Contains(strings.ToLower(msg.From), fromLower) {
			filtered = append(filtered, msg)
		}
	}
	return filtered
}

func runMailCheck(cmd *cobra.Command, args []string) error {
	// Determine which inbox (priority: --identity flag, auto-detect)
	address := ""
	if mailCheckIdentity != "" {
		address = mailCheckIdentity
	} else {
		address = detectSender()
	}

	// All mail uses town beads (two-level architecture)
	workDir, err := findMailWorkDir()
	if err != nil {
		if mailCheckInject {
			// Inject mode: always exit 0, silent on error
			return nil
		}
		return fmt.Errorf("not in a Gas Town workspace: %w", err)
	}

	// Get mailbox
	router := mail.NewRouter(workDir)
	mailbox, err := router.GetMailbox(address)
	if err != nil {
		if mailCheckInject {
			return nil
		}
		return fmt.Errorf("getting mailbox: %w", err)
	}

	// Get unread messages (we need the list for --from filtering and inject)
	messages, err := mailbox.ListUnread()
	if err != nil {
		if mailCheckInject {
			return nil
		}
		return fmt.Errorf("listing unread messages: %w", err)
	}

	// Apply --from filter if specified
	messages = filterMessagesByFrom(messages, mailCheckFrom)
	unread := len(messages)

	// JSON output
	if mailCheckJSON {
		result := map[string]interface{}{
			"address": address,
			"unread":  unread,
			"has_new": unread > 0,
		}
		if mailCheckFrom != "" {
			result["from_filter"] = mailCheckFrom
		}
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		return enc.Encode(result)
	}

	// Inject mode: output system-reminder if mail exists
	if mailCheckInject {
		if unread > 0 {
			fmt.Println("<system-reminder>")
			if mailCheckFrom != "" {
				fmt.Printf("You have %d unread message(s) from %s.\n\n", unread, mailCheckFrom)
			} else {
				fmt.Printf("You have %d unread message(s) in your inbox.\n\n", unread)
			}

			for _, msg := range messages {
				// Include full message content so the worker can act immediately
				// without needing to run 'gt mail read'
				fmt.Printf("--- Message %s ---\n", msg.ID)
				fmt.Printf("From: %s\n", msg.From)
				fmt.Printf("Subject: %s\n", msg.Subject)
				if msg.Priority == mail.PriorityUrgent {
					fmt.Println("Priority: URGENT")
				} else if msg.Priority == mail.PriorityHigh {
					fmt.Println("Priority: HIGH")
				}
				if msg.Type != "" && msg.Type != mail.TypeNotification {
					fmt.Printf("Type: %s\n", msg.Type)
				}
				if msg.Body != "" {
					fmt.Printf("\n%s\n", msg.Body)
				}
				fmt.Println()
			}

			fmt.Println("Run 'gt mail inbox' for full inbox, or 'gt mail mark-read <id>' to acknowledge.")
			fmt.Println("</system-reminder>")
		}
		return nil
	}

	// Normal mode
	if unread > 0 {
		if mailCheckFrom != "" {
			fmt.Printf("%s %d unread message(s) from %s\n", style.Bold.Render("📬"), unread, mailCheckFrom)
		} else {
			fmt.Printf("%s %d unread message(s)\n", style.Bold.Render("📬"), unread)
		}
		return NewSilentExit(0)
	}
	fmt.Println("No new mail")
	return NewSilentExit(1)
}
