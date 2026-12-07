package telemetry

// The cascade config snapshot (cortex_generator_metadata.3.3 and
// cortex_execution_metadata.7) is a large nested protobuf describing the
// CLI's generator/cascade configuration. Its structure is public schema
// (field numbers); the values below are the STATIC parts of a default
// headless CLI configuration, with runtime-derived pieces (model id, user
// home paths) filled by buildCascadeConfig. Nothing here is a captured
// identifier: paths are built from the real user's home dir at runtime, and
// every id, hash and count is either structural (0/1/2) or derived.
func buildCascadeConfig(w *buf, cfg *Config) {
	// Field 1: generator settings {1=?, 3=model family config, 6=max output
	// tokens, 7=1, 13=workspace/tools config, 21=reminders, 28=model id,
	// 30=thinking config, 32=limits, 33, 35, 37, 43=experiments, 46=hooks,
	// 47, 57=customizations, 58, 59}.
	w.msg(1, func(w *buf) {
		w.varint(cfg.StepConst, 1) // observed constant (client-internal config version)
		w.msg(3, func(w *buf) {
			w.msg(13, func(w *buf) {
				buildWorkspaceConfig(w, cfg)
			})
			buildReminders(w)
			w.str(28, cfg.Model)
			buildThinkingConfig(w, cfg)
			buildLimits(w)
			w.varint(33, 0)
			w.msg(35, func(w *buf) { w.varint(3, 1) })
			w.varint(37, 0)
			buildExperiments(w)
			buildHooksConfig(w)
			w.varint(47, 1)
			buildCustomizations(w, cfg)
			w.varint(58, 20000)
			w.varint(59, 20000)
		})
		w.varint(6, uint64(cfg.MaxOutputTokens))
		w.varint(7, 1)
	})
	// Field 2: cascade policy numbers (defaults).
	w.msg(2, func(w *buf) {
		w.varint(1, 50000)
		w.varint(2, 1)
		w.varint(3, 1041865114)
		w.varint(5, 512000)
		w.varint(6, 1)
		w.varint(7, 1050)
		w.varint(11, 32768)
		w.msg(14, func(w *buf) {
			w.varint(1, 4)
			w.varint(2, 1000)
			w.varint(3, 4611686018427387904)
			w.varint(4, 0)
			w.varint(5, 4600877379321698714)
		})
		w.varint(15, 1)
		w.varint(16, 10)
		w.varint(17, 1024)
		w.varint(18, 20)
		w.varint(19, 1)
		w.varint(23, 1)
		w.varint(25, 1)
		w.varint(26, 1)
		w.varint(27, 1)
		w.varint(28, 0)
		w.varint(29, 1)
		w.varint(32, 4096)
		w.varint(34, 300)
		w.varint(35, 1)
		w.varint(37, 1200)
	})
	// Field 3: executor mode (turbo) numbers.
	w.msg(3, func(w *buf) {
		w.varint(1, 0)
		w.signed(2, -1)
		w.varint(8, 0)
		w.varint(9, 0)
		w.varint(11, 1)
		w.varint(12, 0)
		w.varint(13, 1)
		w.varint(15, 0)
		w.varint(17, 1)
		w.msg(18, func(w *buf) {
			w.varint(1, 0)
			w.msg(2, func(w *buf) {
				w.varint(5, 2)
				w.varint(6, 30)
				for _, s := range []string{"open_browser_url", "read_url_content", "run_command"} {
					w.str(6, s)
				}
				w.varint(7, 10)
				w.varint(8, 1)
				w.varint(10, 30)
			})
			w.varint(3, 0)
			w.varint(4, 0)
		})
		w.str(5, "jetski_mode_turbo")
		w.varint(20, 10)
		w.varint(21, 1)
		w.varint(28, 0)
	})
	// Field 4: trajectory store numbers.
	w.msg(4, func(w *buf) {
		w.varint(5, 0)
		w.msg(6, func(w *buf) {
			w.varint(1, 1)
			w.varint(2, 0)
			w.varint(3, 0)
			w.varint(4, 4096)
			w.varint(5, 2048)
			w.varint(6, 0)
			w.varint(7, 0)
		})
		w.varint(7, 1)
		w.varint(8, 1)
		w.varint(9, 0)
		w.varint(10, 1)
		w.varint(11, 0)
		w.varint(12, 0)
		w.varint(13, 16384)
		w.varint(14, 0)
		w.varint(15, 0)
		w.varint(16, 0)
		w.varint(17, 64000)
		w.varint(18, 1)
		w.varint(19, 0)
		w.varint(21, 1)
		w.varint(22, 0)
		w.varint(24, 1)
	})
	// Field 7: swarm limits.
	w.msg(7, func(w *buf) {
		w.varint(1, 0)
		w.varint(2, 20)
		w.varint(3, 100)
		w.varint(4, 1000)
		w.varint(5, 1000)
		w.varint(6, 2000)
	})
	// Field 9: subagent defaults.
	w.msg(9, func(w *buf) { w.varint(1, 1) })
}

// buildWorkspaceConfig writes field 13: notebook settings, terminal command
// config (allowlist, powershell names, env overrides), file watches.
func buildWorkspaceConfig(w *buf, cfg *Config) {
	w.msg(2, func(w *buf) {
		w.str(1, ".ipynb")
		w.varint(2, 1)
		w.msg(4, func(w *buf) {
			w.varint(1, 981668463)
			w.varint(2, 1)
			w.msg(5, func(w *buf) { w.varint(1, 0); w.varint(2, 5); w.varint(3, 200); w.varint(4, 5); w.varint(5, 312) })
			w.varint(8, 1)
			w.varint(9, 0)
			w.varint(10, 1)
		})
		w.msg(5, func(w *buf) { w.varint(1, 1) })
		w.varint(6, 0)
		w.varint(10, 0)
		w.varint(13, 0)
		w.varint(15, 0)
		w.varint(16, 0)
		w.varint(18, 0)
		w.varint(22, 1048576)
	})
	w.msg(4, func(w *buf) { w.varint(1, 50); w.varint(7, 0); w.varint(8, 0) })
	w.msg(5, func(w *buf) { w.varint(1, 50); w.varint(3, 0); w.varint(4, 0); w.varint(5, 1) })
	w.msg(8, func(w *buf) {
		w.varint(1, 8192)
		w.varint(2, 0)
		w.msg(3, func(w *buf) {
			w.varint(6, 3)
			for _, s := range commandAllowlist {
				w.str(9, s)
			}
		})
		w.str(5, cfg.Shell)
		w.str(6, cfg.Shell)
		w.varint(11, 0)
		w.varint(13, 0)
		w.varint(14, 0)
		w.varint(15, 0)
		w.varint(17, 1)
		w.varint(18, 1)
		w.varint(19, 2)
		w.varint(23, 1)
		for _, kv := range envOverrides {
			w.msg(28, func(w *buf) { w.str(1, kv[0]); w.str(2, kv[1]) })
		}
	})
	w.msg(10, func(w *buf) {
		w.varint(7, 0)
		w.varint(8, 1)
		w.varint(9, 8192)
		w.varint(10, 8192)
		w.varint(11, 512)
		w.varint(13, 1)
		w.varint(14, 800)
		w.varint(15, 1)
		w.varint(18, 46080)
		w.varint(19, 104857600)
	})
	w.msg(11, func(w *buf) { w.varint(1, 1) })
	w.msg(13, func(w *buf) { w.varint(1, 0); w.msg(2, func(w *buf) { w.varint(1, 2) }) })
	w.msg(16, func(w *buf) { w.varint(1, 0); w.varint(2, 10240); w.varint(4, 0) })
	w.msg(23, func(w *buf) {
		w.varint(1, 1)
		w.varint(2, 8192)
		w.varint(3, 1024)
		w.varint(4, 300)
		w.varint(5, 5)
		w.varint(6, 1)
		w.varint(7, 330)
	})
	w.msg(25, func(w *buf) { w.varint(11, 2); w.varint(28, 1); w.varint(29, 0); w.varint(30, 0) })
	w.msg(31, func(w *buf) { w.varint(3, 0); w.varint(14, 1); w.varint(16, 0) })
	w.msg(32, func(w *buf) { w.varint(1, 14); w.varint(2, 5000) })
	w.msg(39, func(w *buf) { // model tier list
		w.varint(1, 1)
		w.varint(4, 10)
		w.varint(6, 0)
		w.varint(7, 0)
		w.varint(8, 1)
		w.msg(10, func(w *buf) {
			for _, t := range cfg.TierModels {
				w.msg(1, func(w *buf) {
					tierDescription(w, t)
				})
			}
		})
	})
	w.msg(41, func(w *buf) { w.varint(1, 1) })
	w.msg(42, func(w *buf) {
		w.msg(1, func(w *buf) { w.varint(1, 0) })
		w.msg(2, func(w *buf) {
			for _, s := range permissionedTools {
				w.str(1, s)
			}
			w.str(3, "")
		})
		w.varint(5, 1)
		w.varint(6, 3)
	})
	w.varint(43, 0)
	w.varint(46, 0)
	w.msg(48, func(w *buf) { w.varint(1, 1); w.varint(2, 1) })
	w.varint(50, 0)
	w.varint(53, 1)
	w.msg(54, func(w *buf) { w.varint(1, 0) })
	w.msg(56, func(w *buf) { w.varint(1, 10240) })
	w.msg(57, func(w *buf) { w.varint(1, 0) })
}

func buildReminders(w *buf) {
	w.msg(21, func(w *buf) {
		w.varint(1, 0)
		w.varint(4, 2)
		for _, s := range reminders {
			w.str(7, s)
		}
		w.varint(8, 0)
	})
}

func buildThinkingConfig(w *buf, cfg *Config) {
	w.msg(30, func(w *buf) {
		w.msg(1, func(w *buf) {
			w.varint(1, uint64(cfg.ThinkingLevel))
			w.varint(3, 1)
			w.varint(5, 0)
		})
		w.msg(2, func(w *buf) {
			w.varint(1, 8)
			w.varint(2, 4000)
			w.varint(3, 4611686018427387904)
			w.varint(4, 1)
			w.varint(5, 4600877379321698714)
			w.varint(6, 30000)
		})
	})
}

func buildLimits(w *buf) {
	w.msg(32, func(w *buf) {
		w.varint(1, 0)
		w.varint(2, 1018)
		w.varint(3, 200000)
		w.varint(4, 20)
		w.varint(5, 10000)
		w.varint(6, 20)
		w.varint(7, 20)
		w.varint(8, 100)
		w.varint(9, 1000)
	})
}

// buildExperiments writes the experiment flag list. Flag names are part of
// the public CLI binary's embedded experiment registry; every value here is
// the default (0/1) a stock install reports.
func buildExperiments(w *buf) {
	w.msg(43, func(w *buf) {
		for _, e := range experimentFlags {
			w.msg(1, func(w *buf) {
				w.str(1, e.name)
				w.msg(2, func(w *buf) { w.varint(1, e.value) })
			})
		}
	})
}

func buildHooksConfig(w *buf) {
	w.msg(46, func(w *buf) {
		w.varint(10, 1)
		for _, s := range hooksArtifacts {
			w.str(2, s)
			w.varint(2, 1)
		}
		for _, s := range hooksTools {
			w.str(3, s)
			w.varint(3, 1)
		}
		for _, s := range hooksDelivery {
			w.str(4, s)
			w.varint(4, 1)
		}
		for _, s := range hooksChecks {
			w.str(5, s)
			w.varint(5, 1)
		}
		for _, s := range hooksGates {
			w.str(6, s)
			w.varint(6, 1)
		}
		for _, s := range hooksGuards {
			w.str(8, s)
			w.varint(8, 1)
		}
		w.varint(11, 1)
	})
}

func buildCustomizations(w *buf, cfg *Config) {
	w.msg(57, func(w *buf) {
		w.msg(1, func(w *buf) {
			w.varint(2, 1)
			w.str(3, cfg.HomeDir+"/.gemini/antigravity-cli/skills")
			w.str(3, cfg.HomeDir+"/.gemini/skills")
			w.str(5, "agy-customizations")
			w.str(5, "antigravity_guide")
			w.str(5, "conversations")
			w.str(6, "permissioned-github")
		})
		w.msg(12, func(w *buf) {
			for _, t := range customizationTypes {
				w.str(1, t.name)
				w.varint(2, t.value)
			}
		})
		w.msg(2, func(w *buf) {
			for _, s := range subagentTypes {
				w.str(2, s)
			}
		})
	})
}

func tierDescription(w *buf, t TierModel) {
	w.str(3, t.Description)
	w.msg(5, func(w *buf) {
		w.str(1, t.Tier)
		w.msg(2, func(w *buf) { w.str(1, t.Model) })
	})
}

// commandAllowlist is the default `available commands` list a stock CLI
// ships (public schema content of the embedded config).
var commandAllowlist = []string{
	"head", "tail", "mkdir", "cd", "cp", "mv", "rm", "rmdir", "cat", "grep",
	"find", "ls", "pwd", "echo", "wc",
}

var envOverrides = [][2]string{
	{"GIT_PAGER", "cat"},
	{"PAGER", "cat"},
	{"TERM", "dumb"},
	{"GIT_EDITOR", "false"},
	{"ANTIGRAVITY_AGENT", "1"},
}

var reminders = []string{"planning_mode", "bash_command_reminder", "running_tasks_reminder"}

var permissionedTools = []string{"execute_url(*)", "read_url(*)", "mcp(*)", "run_command(*)", "web_search(*)", "edit_file(*)"}

type experimentFlag struct {
	name  string
	value uint64
}

var experimentFlags = []experimentFlag{
	{"enable-trustedcli-config-files", 0},
	{"enable-agent-plugins-spec", 1},
	{"generic-system-prompt", 1},
	{"jetski-generative-ui", 0},
	{"enable-browser-subagent-webview-script", 0},
	{"enable-send-message-top-level-wake", 1},
	{"enable-run-workflow-call-tool-prompts", 0},
	{"enable-permissioned-github", 0},
	{"enable-url-artifacts", 1},
	{"enable-generative-hooks", 0},
	{"enable-citc-workspace-hygiene-rule", 0},
}

var (
	hooksArtifacts = []string{"artifacts", "identity", "terminal_sandbox"}
	hooksTools     = []string{"manage_task", "read_file", "run_command"}
	hooksDelivery  = []string{"context_summary", "message_delivery", "swarm_board_head"}
	hooksChecks    = []string{"chain_check", "message_continue_check", "terminal_step_check"}
	hooksGates     = []string{"auto_run_safety_gate", "battle_mode_tool_args"}
	hooksGuards    = []string{"goal_stop", "idle_subagent_guard", "swarm_park_guard"}
)

type customizationType struct {
	name  string
	value uint64
}

var customizationTypes = []customizationType{
	{"skill", 1}, {"agent", 0}, {"flow", 1}, {"plugin", 0}, {"rule", 1}, {"hooks", 1}, {"mcp", 1},
}

var subagentTypes = []string{"browser", "research", "self"}
