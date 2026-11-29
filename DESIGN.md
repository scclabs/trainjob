---
version: alpha
name: Vercel Analysis
description: An analysis of Vercel's design language — the Geist system, a stark black-on-near-white developer-platform aesthetic where a single ink tone carries every heading, CTA, and border, and the only color the page allows itself is a multi-stop mesh gradient (cyan / blue / violet / magenta / amber) confined to the hero. Geist Sans drives tightly-tracked display type, Geist Mono labels the technical eyebrows, and pill-shaped black buttons mark the marketing CTAs while 6px square buttons handle app and nav chrome.

colors:
  primary: "#171717"
  on-primary: "#ffffff"
  ink: "#171717"
  body: "#4d4d4d"
  mute: "#8f8f8f"
  faint: "#a1a1a1"
  hairline: "#ebebeb"
  hairline-soft: "#f2f2f2"
  canvas: "#fafafa"
  canvas-elevated: "#ffffff"
  link: "#0070f3"
  link-deep: "#0761d1"
  link-soft: "#d3e5ff"
  error: "#ee0000"
  error-deep: "#c50000"
  warning: "#f5a623"
  warning-soft: "#ffefcf"
  warning-deep: "#ab570a"
  violet: "#7928ca"
  violet-soft: "#d8ccf1"
  cyan: "#50e3c2"
  cyan-soft: "#aaffec"
  pink: "#ff0080"
  magenta: "#eb367f"
  gradient-develop-start: "#007cf0"
  gradient-develop-end: "#00dfd8"
  gradient-preview-start: "#7928ca"
  gradient-preview-end: "#ff0080"
  gradient-ship-start: "#ff4d4d"
  gradient-ship-end: "#f9cb28"

typography:
  display-xl:
    fontFamily: Geist, Arial, sans-serif
    fontSize: 48px
    fontWeight: 600
    lineHeight: 48px
    letterSpacing: -2.4px
  heading-lg:
    fontFamily: Geist, Arial, sans-serif
    fontSize: 32px
    fontWeight: 600
    lineHeight: 40px
    letterSpacing: -1.28px
  heading-md:
    fontFamily: Geist, Arial, sans-serif
    fontSize: 20px
    fontWeight: 600
    lineHeight: 28px
    letterSpacing: -0.4px
  label-sm:
    fontFamily: Geist, Arial, sans-serif
    fontSize: 14px
    fontWeight: 500
    lineHeight: 20px
    letterSpacing: -0.28px
  mono-eyebrow:
    fontFamily: Geist Mono, ui-monospace, SFMono-Regular, Menlo, monospace
    fontSize: 12px
    fontWeight: 500
    lineHeight: 16px
    letterSpacing: 0
  body-lg:
    fontFamily: Geist, Arial, sans-serif
    fontSize: 16px
    fontWeight: 400
    lineHeight: 24px
    letterSpacing: 0
  body-md:
    fontFamily: Geist, Arial, sans-serif
    fontSize: 14px
    fontWeight: 400
    lineHeight: 20px
    letterSpacing: 0
  body-sm:
    fontFamily: Geist, Arial, sans-serif
    fontSize: 12px
    fontWeight: 400
    lineHeight: 16px
    letterSpacing: 0
  button-lg:
    fontFamily: Geist, Arial, sans-serif
    fontSize: 16px
    fontWeight: 500
    lineHeight: 20px
    letterSpacing: 0
  button-md:
    fontFamily: Geist, Arial, sans-serif
    fontSize: 14px
    fontWeight: 500
    lineHeight: 20px
    letterSpacing: 0
  code:
    fontFamily: Geist Mono, ui-monospace, SFMono-Regular, Menlo, monospace
    fontSize: 14px
    fontWeight: 400
    lineHeight: 20px
    letterSpacing: 0

rounded:
  none: 0px
  sm: 6px
  md: 12px
  lg: 16px
  pill-category: 64px
  pill: 100px
  full: 9999px

spacing:
  xxs: 4px
  xs: 8px
  sm: 12px
  md: 16px
  lg: 24px
  xl: 32px
  2xl: 40px
  3xl: 64px
  4xl: 96px
  section: 128px

components:
  nav-bar:
    backgroundColor: "{colors.canvas}"
    textColor: "{colors.body}"
    typography: "{typography.body-md}"
    borderColor: "{colors.hairline}"
    padding: "{spacing.sm} {spacing.lg}"
  nav-link:
    textColor: "{colors.body}"
    typography: "{typography.body-md}"
    rounded: "{rounded.full}"
    padding: "{spacing.xs} {spacing.sm}"
  button-primary:
    backgroundColor: "{colors.primary}"
    textColor: "{colors.on-primary}"
    typography: "{typography.button-lg}"
    rounded: "{rounded.pill}"
    padding: "0px 14px"
  button-secondary:
    backgroundColor: "{colors.canvas-elevated}"
    textColor: "{colors.ink}"
    typography: "{typography.button-lg}"
    rounded: "{rounded.pill}"
    padding: "0px 14px"
  button-primary-sm:
    backgroundColor: "{colors.primary}"
    textColor: "{colors.on-primary}"
    typography: "{typography.button-md}"
    rounded: "{rounded.sm}"
    padding: "0px 6px"
  button-ghost-sm:
    backgroundColor: "{colors.canvas-elevated}"
    textColor: "{colors.ink}"
    borderColor: "{colors.hairline}"
    typography: "{typography.button-md}"
    rounded: "{rounded.sm}"
    padding: "0px 6px"
  button-category-pill:
    backgroundColor: "{colors.canvas-elevated}"
    textColor: "{colors.ink}"
    typography: "{typography.button-md}"
    rounded: "{rounded.pill-category}"
    padding: "0px 16px"
  button-icon-circular:
    backgroundColor: "{colors.canvas-elevated}"
    textColor: "{colors.ink}"
    borderColor: "{colors.hairline}"
    typography: "{typography.body-lg}"
    rounded: "{rounded.full}"
    padding: "0px"
  text-input:
    backgroundColor: "{colors.canvas-elevated}"
    textColor: "{colors.ink}"
    borderColor: "{colors.hairline}"
    typography: "{typography.body-md}"
    rounded: "{rounded.sm}"
    padding: "{spacing.xs} {spacing.sm}"
  feature-card:
    backgroundColor: "{colors.canvas-elevated}"
    textColor: "{colors.ink}"
    borderColor: "{colors.hairline}"
    typography: "{typography.body-md}"
    rounded: "{rounded.md}"
    padding: "{spacing.lg}"
  feature-card-elevated:
    backgroundColor: "{colors.canvas-elevated}"
    textColor: "{colors.ink}"
    borderColor: "{colors.hairline}"
    typography: "{typography.body-md}"
    rounded: "{rounded.md}"
    padding: "{spacing.lg}"
  pricing-card:
    backgroundColor: "{colors.canvas-elevated}"
    textColor: "{colors.ink}"
    borderColor: "{colors.hairline}"
    typography: "{typography.body-md}"
    rounded: "{rounded.lg}"
    padding: "{spacing.xl}"
  code-block:
    backgroundColor: "{colors.canvas-elevated}"
    textColor: "{colors.ink}"
    borderColor: "{colors.hairline}"
    typography: "{typography.code}"
    rounded: "{rounded.md}"
    padding: "{spacing.md}"
  logo-strip:
    backgroundColor: "{colors.canvas}"
    textColor: "{colors.mute}"
    typography: "{typography.body-md}"
    padding: "{spacing.xl} {spacing.lg}"
  hero-band:
    backgroundColor: "{colors.canvas}"
    textColor: "{colors.ink}"
    typography: "{typography.display-xl}"
    padding: "{spacing.section} {spacing.lg}"
  cta-band:
    backgroundColor: "{colors.canvas}"
    textColor: "{colors.ink}"
    typography: "{typography.display-xl}"
    padding: "{spacing.4xl} {spacing.lg}"
  footer:
    backgroundColor: "{colors.canvas}"
    textColor: "{colors.body}"
    typography: "{typography.body-md}"
    borderColor: "{colors.hairline}"
    padding: "{spacing.3xl} {spacing.lg}"

---


## 概述

Vercel 的 Geist 设计体系奉行“克制的减法”。页面以近白色画布（`{colors.canvas}` — `#fafafa`）承载近黑色文字墨迹（`{colors.ink}` — `#171717`），其余视觉元素极少抢夺注意力。标题、正文、主操作按钮以及划分每张卡片的 `1px` 细边框均取自同一套中性灰阶阶梯。全页唯一允许出现大面积色彩的区域是 Hero 区块：柔和的多段**网格渐变（mesh gradient）**——青色、蓝色、紫罗兰、品红与琥珀色——在主标题旁隐约展开，构成整套设计全部的装饰语言；其余区域一律保持高度克制。

排版承担核心层级表达。**Geist Sans** 以紧凑字距配合 `weight: 600` 排版主视觉标题（Hero H1 字距低至 `-2.4px`），**Geist Mono** 则用作全大写小号导语眉标（eyebrow），使区块结构如工程规格说明书般清晰。按钮依据场景分为两种形态：营销转化主按钮采用全圆角黑色**胶囊按钮**（`{rounded.pill}` — `100px`），而导航栏与应用内控制按钮采用紧凑的 `6px` 小方角按钮（`{rounded.sm}`），通过形态差异明确区分所处界面层级。

页面层级极轻。卡片使用纯白底色（`{colors.canvas-elevated}`）置于 `#fafafa` 画布之上，通过 `1px` 极细描边（`{colors.hairline}` — `#ebebeb`）与极微弱的双层投影区分边界。特性区块由精准的细边框网格构成，内置同款黑白线稿风格的节点拓扑或代码编辑器示意图。整套语言简洁、精确、克制。

**核心特征：**
- 单一近黑墨色（`{colors.ink}`）承载标题、正文、主按钮与边框，置于近白画布（`{colors.canvas}`）上，接近零彩色干扰。
- 多段网格渐变（青 → 蓝 → 紫 → 品红 → 琥珀）是唯一的装饰系统，仅限特定视区。
- 按钮按语境二分：营销主操作为全圆角黑胶囊（`{rounded.pill}`），应用与导航控件为 `6px` 小方角（`{rounded.sm}`）。
- 标题采用紧字距 Geist Sans，小号技术眉标采用大写 Geist Mono（`{typography.mono-eyebrow}`）。
- `1px` 细线白卡网格为主表面；层次感依靠细边框与极轻投影，不使用重度阴影。

## 色彩规范

### 品牌与强调色
- **Ink（墨色）**（`{colors.primary}` / `{colors.ink}` — `#171717`）：核心近黑色，用于标题、主按钮填充与最高对比度文本，搭配 `{colors.on-primary}`（纯白 `#ffffff`）。
- **Accent Blue（强调蓝）**（`{colors.link}` — `#0070f3`）：行内链接、焦点框与高亮状态色；按压态使用深蓝 `{colors.link-deep}`（`#0761d1`），浅背景高亮使用 `{colors.link-soft}`（`#d3e5ff`）。
- **辅色系列**：`{colors.violet}`（`#7928ca`）、`{colors.cyan}`（`#50e3c2`）、`{colors.pink}`（`#ff0080`）、`{colors.magenta}`（`#eb367f`）仅克制地用于插画点缀，不作通用控件底色。

### 表面与文字阶梯
- **画布与表面**：`{colors.canvas}`（`#fafafa`）作为页面底色；`{colors.canvas-elevated}`（`#ffffff`）作为卡片与输入框抬升底色；`{colors.hairline-soft}`（`#f2f2f2`）用于极浅交替面板。
- **文字阶梯**：主标题 `{colors.ink}`（`#171717`）→ 正文与导航 `{colors.body}`（`#4d4d4d`）→ 次要元数据 `{colors.mute}`（`#8f8f8f`）→ 占位符与禁用 `{colors.faint}`（`#a1a1a1`）。
- **边框**：`{colors.hairline}`（`#ebebeb`）作为卡片、输入框与分隔线的统一 `1px` 边框色。
- **语义状态色**：`{colors.error}`（`#ee0000` / `{colors.error-deep}` `#c50000`）、`{colors.warning}`（`#f5a623` / `{colors.warning-soft}` / `{colors.warning-deep}` `#ab570a`）、成功态复用 `{colors.link}`。

## 字体与排版层级

- **字体族**：正文与标题使用 **Geist Sans**（回退 `Arial, sans-serif`，开源替选 `Inter`）；代码、ID 与技术眉标使用 **Geist Mono**（回退等宽字体，开源替选 `JetBrains Mono`）。

| Token | 字号 | 字重 | 行高 | 字距 | 用途 |
|---|---|---|---|---|---|
| `{typography.display-xl}` | 48px | 600 | 48px | -2.4px | 主视觉大标题 |
| `{typography.heading-lg}` | 32px | 600 | 40px | -1.28px | 一级区块标题 |
| `{typography.heading-md}` | 20px | 600 | 28px | -0.4px | 子区块与卡片标题 |
| `{typography.label-sm}` | 14px | 500 | 20px | -0.28px | 强调标签与导航高亮 |
| `{typography.mono-eyebrow}` | 12px | 500 | 16px | 0 | 大写 Geist Mono 区块眉标 |
| `{typography.body-lg}` | 16px | 400 | 24px | 0 | 导语段落 |
| `{typography.body-md}` | 14px | 400 | 20px | 0 | 默认正文、导航链接与表格单元 |
| `{typography.body-sm}` | 12px | 400 | 16px | 0 | 说明文字、脚注与元数据 |
| `{typography.button-lg}` | 16px | 500 | 20px | 0 | 大号主操作按钮文字 |
| `{typography.button-md}` | 14px | 500 | 20px | 0 | 导航与控制面板按钮文字 |
| `{typography.code}` | 14px | 400 | 20px | 0 | 代码块与行内等宽文本 |

## 间距、栅格、层次与圆角

- **间距基准**：基于 `4px` 步进（`4 / 8 / 12 / 16 / 24 / 32 / 40 / 64 / 96 / 128px`），卡片内边距 `24–32px`，内容最大宽度居中 `1200px`，响应式断点为 `640px`（Mobile）、`768px`（Tablet）、`1024px`（Laptop）、`1200px+`（Desktop）。
- **层次深度**：Level 0 扁平 `1px` 细线；Level 1 细线加微弱 `0px 1px 1px rgba(0,0,0,0.04)` 投影；Level 2 浮动菜单/弹窗叠层微阴影。
- **圆角尺度**：`{rounded.sm}` `6px`（应用按钮、输入框）、`{rounded.md}` `12px`（卡片、代码块）、`{rounded.lg}` `16px`（大面板）、`{rounded.pill}` `100px`（营销胶囊按钮）、`{rounded.full}` `9999px`（圆形图标按钮）。

## 设计禁忌（Do's and Don'ts）

- **应当**：保持近白画布与近黑文字的高对比度黑白基调；优先用 `1px` `hairline` 边框而非重阴影划分结构；仅在语义状态和链接处审慎用色；严格区分 `Ink → Body → Mute → Faint` 四级灰度文字阶梯。
- **避免**：避免大面积铺设高饱和彩色 chrome；避免混用胶囊按钮与 `6px` 控件圆角；避免使用纯黑 `#000000` 正文或重度模糊投影。

## TrainJob 运维看板主题约束

`TrainJob` 算子内置的 Web 看板定位为**运维观测界面**而非营销落地页：保留 Geist 近白画布与近黑文字基底，仅将色彩严格用于表达任务运行状态：

| Token | 颜色值 | 状态语义 |
|---|---|---|
| accent | `#0070f3` | 链接、焦点框、主动作强调 |
| success | `#00a86b` | 运行中 / 成功 |
| warning | `#f5a623` | 启动中 / 恢复中 / 排队中 |
| danger | `#ee0000` | 失败 / 已中断 |
| mute | `#8f8f8f` | 已停止、次要元数据 |
| canvas | `#fafafa` | 页面背景 |
| hairline | `#ebebeb` | 1px 表格分割线与卡片边框 |

看板约束规则：
- 字体规范：数值与常规文本使用 Geist Sans，标签、ID、阶段名称（Phase）与计量数字使用 Geist Mono。
- 表格作为核心展示表面：14px 行高、`1px` `hairline` 横向分隔线，不使用斑马纹交替背景。
- 阶段状态使用 `6px` 圆点加等宽文本标签，禁止使用彩色胶囊徽章。
- 计量时长使用等宽字体并右对齐（例如 `3h 12m`）。
- 看板页面禁止使用渐变效果，仅采用浅色主题。
