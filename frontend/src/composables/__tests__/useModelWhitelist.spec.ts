import { describe, expect, it, vi } from 'vitest'

vi.mock('@/api/admin/accounts', () => ({
  getAntigravityDefaultModelMapping: vi.fn()
}))

import { getAntigravityDefaultModelMapping } from '@/api/admin/accounts'
import { allModels, buildModelMappingObject, fetchAntigravityDefaultMappings, getModelsByPlatform, getPresetMappingsByPlatform, splitModelMappingObject } from '../useModelWhitelist'

describe('useModelWhitelist', () => {
  it('openai 模型列表包含 GPT-5.4 官方快照', () => {
    const models = getModelsByPlatform('openai')

    expect(models).toContain('gpt-5.4')
    expect(models).toContain('gpt-5.4-mini')
    expect(models).toContain('gpt-5.4-2026-03-05')
    expect(models).toContain('codex-auto-review')
    expect(models).toContain('gpt-5.6')
  })

  it('openai 模型列表不再暴露已下线的 ChatGPT 登录 Codex 模型', () => {
    const models = getModelsByPlatform('openai')

    expect(models).not.toContain('gpt-5')
    expect(models).not.toContain('gpt-5.1')
    expect(models).not.toContain('gpt-5.1-codex')
    expect(models).not.toContain('gpt-5.1-codex-max')
    expect(models).not.toContain('gpt-5.1-codex-mini')
    expect(models).not.toContain('gpt-5.2-codex')
  })

  it('antigravity 模型列表包含图片模型兼容项', () => {
    const models = getModelsByPlatform('antigravity')

    expect(models).toContain('gemini-2.5-flash-image')
    expect(models).toContain('gemini-3.1-flash-image')
    expect(models).toContain('gemini-3-pro-image')
  })

  it.each(['antigravity'])('%s 模型列表包含 Gemini 3.7, 3.6 和 3.1 Flash Lite', (platform) => {
    const models = getModelsByPlatform(platform)

    expect(models).toContain('gemini-3.1-flash-lite')
    expect(models).toContain('gemini-3.7-flash')
    expect(models).not.toContain('gemini-3.7-flash-high')
    expect(models).not.toContain('gemini-3.7-flash-medium')
    expect(models).not.toContain('gemini-3.7-flash-low')
    expect(models).toContain('gemini-3.8-flash')
    expect(models).not.toContain('gemini-3.8-flash-high')
    expect(models).not.toContain('gemini-3.8-flash-medium')
    expect(models).not.toContain('gemini-3.8-flash-low')
    expect(models).toContain('gemini-3.6-flash')
    expect(models).toContain('gemini-3.6-flash-high')
    expect(models).toContain('gemini-3.6-flash-medium')
    expect(models).toContain('gemini-3.6-flash-low')
  })

  it('antigravity lists Gemini 4 and Claude 5.5 as slider aliases, not exact tiers', () => {
    const models = getModelsByPlatform('antigravity')
    const presets = getPresetMappingsByPlatform('antigravity')

    for (const alias of ['gemini-4-neon', 'gemini-4-carbon', 'gemini-4-argon', 'gemini-4-hydrogen', 'claude-opus-5-5', 'claude-sonnet-5-5']) {
      expect(models).toContain(alias)
      expect(presets).toEqual(expect.arrayContaining([expect.objectContaining({ from: alias, to: alias })]))
    }
    expect(models.some((m) => /^(gemini-4-|claude-(opus|sonnet)-5-5-).*-(low|medium|high|xhigh)$/.test(m))).toBe(false)
  })

  it('antigravity_native lists exactly the five agy 1.5.25 families with their tiers', () => {
    expect(getModelsByPlatform('antigravity_native')).toEqual([
      'gemini-4-neon', 'gemini-4-neon-low', 'gemini-4-neon-medium', 'gemini-4-neon-high', 'gemini-4-neon-xhigh',
      'gemini-4-carbon', 'gemini-4-carbon-low', 'gemini-4-carbon-medium', 'gemini-4-carbon-high',
      'gemini-4-hydrogen', 'gemini-4-hydrogen-low', 'gemini-4-hydrogen-medium', 'gemini-4-hydrogen-high', 'gemini-4-hydrogen-xhigh',
      'claude-opus-5-5', 'claude-opus-5-5-low', 'claude-opus-5-5-medium', 'claude-opus-5-5-high',
      'claude-sonnet-5-5', 'claude-sonnet-5-5-low', 'claude-sonnet-5-5-medium', 'claude-sonnet-5-5-high'
    ])
  })

  it('全局模型选项包含 Antigravity 独占模型且没有重复项', () => {
    const values = allModels.map((model) => model.value)

    expect(values).toContain('gemini-3.1-flash-lite')
    expect(values).toContain('gemini-3.7-flash')
    expect(values).not.toContain('gemini-3.7-flash-high')
    expect(values).not.toContain('gemini-3.7-flash-medium')
    expect(values).not.toContain('gemini-3.7-flash-low')
    expect(values).toContain('gemini-3.8-flash')
    expect(values).not.toContain('gemini-3.8-flash-high')
    expect(values).not.toContain('gemini-3.8-flash-medium')
    expect(values).not.toContain('gemini-3.8-flash-low')
    expect(values).toContain('gemini-3.6-flash')
    expect(new Set(values).size).toBe(values.length)
  })

  it('Antigravity Native 预设映射仅包含五个家族别名透传', () => {
    const presets = getPresetMappingsByPlatform('antigravity_native')
    expect(presets.map((p) => [p.from, p.to])).toEqual(
      ['gemini-4-neon', 'gemini-4-carbon', 'gemini-4-hydrogen', 'claude-opus-5-5', 'claude-sonnet-5-5'].map((f) => [f, f])
    )
  })

  it('Claude 模型列表包含新发布的 Claude 模型', () => {
    expect(getModelsByPlatform('claude')).toContain('claude-fable-5')
    expect(getModelsByPlatform('antigravity')).toContain('claude-fable-5')
    expect(getModelsByPlatform('claude')).toContain('claude-opus-4-8')
    expect(getModelsByPlatform('antigravity')).toContain('claude-opus-4-8')
  })

  it('xAI 模型列表包含 Grok 4.5 官方模型和别名', () => {
    const models = getModelsByPlatform('grok')

    expect(models).toContain('grok-4.5')
    expect(models).toContain('grok-4.5-latest')
    expect(models).toContain('grok-build-latest')
  })

  it('combined 模式支持 Grok 4.5 官方别名映射', () => {
    const mapping = buildModelMappingObject(
      'combined',
      ['grok-4.5'],
      [
        { from: 'grok-latest', to: 'grok-4.5' },
        { from: 'grok-4.5-latest', to: 'grok-4.5' },
        { from: 'grok-build-latest', to: 'grok-4.5' }
      ]
    )

    expect(mapping).toEqual({
      'grok-4.5': 'grok-4.5',
      'grok-latest': 'grok-4.5',
      'grok-4.5-latest': 'grok-4.5',
      'grok-build-latest': 'grok-4.5'
    })
  })

  it('grok 模型列表包含 Composer 默认项和兼容别名', () => {
    const models = getModelsByPlatform('grok')

    expect(models).toContain('grok-composer-2.5-fast')
    expect(models).toContain('grok-composer')
    expect(models).toContain('composer-2.5')
  })

  it('gemini 模型列表包含原生生图模型', () => {
    const models = getModelsByPlatform('gemini')

    expect(models).toContain('gemini-2.5-flash-image')
    expect(models).toContain('gemini-3.1-flash-image')
    expect(models.indexOf('gemini-3.1-flash-image')).toBeLessThan(models.indexOf('gemini-2.0-flash'))
    expect(models.indexOf('gemini-2.5-flash-image')).toBeLessThan(models.indexOf('gemini-2.5-flash'))
  })

  it('antigravity 模型列表会把新的 Gemini 图片模型排在前面', () => {
    const models = getModelsByPlatform('antigravity')

    expect(models.indexOf('gemini-3.1-flash-image')).toBeLessThan(models.indexOf('gemini-2.5-flash'))
    expect(models.indexOf('gemini-2.5-flash-image')).toBeLessThan(models.indexOf('gemini-2.5-flash-lite'))
  })

  it('antigravity 模型列表包含 Gemini 3.1 Pro 通用别名', () => {
    const models = getModelsByPlatform('antigravity')

    expect(models).toContain('gemini-3.1-pro')
  })

  it('whitelist 模式会忽略通配符条目', () => {
    const mapping = buildModelMappingObject('whitelist', ['claude-*', 'gemini-3.1-flash-image'], [])
    expect(mapping).toEqual({
      'gemini-3.1-flash-image': 'gemini-3.1-flash-image'
    })
  })

  it('whitelist 模式会保留 GPT-5.4 官方快照的精确映射', () => {
    const mapping = buildModelMappingObject('whitelist', ['gpt-5.4-2026-03-05'], [])

    expect(mapping).toEqual({
      'gpt-5.4-2026-03-05': 'gpt-5.4-2026-03-05'
    })
  })

  it('whitelist keeps GPT-5.4 mini exact mappings', () => {
    const mapping = buildModelMappingObject('whitelist', ['gpt-5.4-mini'], [])

    expect(mapping).toEqual({
      'gpt-5.4-mini': 'gpt-5.4-mini'
    })
  })

  it('combined 模式会同时保留白名单身份映射和模型映射', () => {
    const mapping = buildModelMappingObject(
      'combined',
      ['gpt-5.4', 'claude-*'],
      [
        { from: 'gpt-latest', to: 'gpt-5.4' },
        { from: 'gpt-5.4', to: 'gpt-5.4-mini' }
      ]
    )

    expect(mapping).toEqual({
      'gpt-5.4': 'gpt-5.4-mini',
      'gpt-latest': 'gpt-5.4'
    })
  })

  it('splitModelMappingObject 会把身份映射还原成白名单，其余保留为映射', () => {
    const parsed = splitModelMappingObject({
      'gpt-5.4': 'gpt-5.4',
      'gpt-latest': 'gpt-5.4',
      ' ': 'gpt-empty',
      broken: 123
    })

    expect(parsed).toEqual({
      allowedModels: ['gpt-5.4'],
      modelMappings: [{ from: 'gpt-latest', to: 'gpt-5.4' }]
    })
  })

  it('antigravity_native 默认映射按平台请求并分别缓存', async () => {
    const fetchMapping = vi.mocked(getAntigravityDefaultModelMapping)
    fetchMapping.mockImplementation(async (platform?: string) =>
      platform === 'antigravity_native' ? { 'gemini-4-neon': 'gemini-4-neon' } : { 'gemini-3.8-flash': 'gemini-3.8-flash' }
    )

    expect(await fetchAntigravityDefaultMappings('antigravity_native')).toEqual([{ from: 'gemini-4-neon', to: 'gemini-4-neon' }])
    expect(await fetchAntigravityDefaultMappings('antigravity')).toEqual([{ from: 'gemini-3.8-flash', to: 'gemini-3.8-flash' }])
    expect(await fetchAntigravityDefaultMappings('antigravity_native')).toEqual([{ from: 'gemini-4-neon', to: 'gemini-4-neon' }])
    expect(fetchMapping.mock.calls).toEqual([['antigravity_native'], ['antigravity']])
  })
})
