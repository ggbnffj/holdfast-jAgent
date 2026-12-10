package io.github.ggbnffj.holdfast.samples.muse.security;

import cn.dev33.satoken.stp.StpInterface;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.Set;

/**
 * 用 Sa-Token 角色表达宿主审批人：只有 alice 具有 approver 角色，bob 等其它登录标识没有角色。
 *
 * 测试接缝说明：审批入口先看登录态，再看角色；内核只接收审批人标识，权限仍由内核的审批策略裁定。
 *
 * @author liushuo
 * @date 2026/12/10
 */
@Component
public class MuseStpInterface implements StpInterface {

    /** 审批人角色名。 */
    public static final String APPROVER_ROLE = "approver";

    /** 样板里被授予审批人角色的登录标识。 */
    private static final Set<String> APPROVERS = Set.of("alice");

    /**
     * 样板不细分功能权限，一律返回空。
     *
     * @param loginId   登录标识
     * @param loginType 登录类型
     * @return 空权限列表
     */
    @Override
    public List<String> getPermissionList(Object loginId, String loginType) {
        return List.of();
    }

    /**
     * 只有样板审批人具有审批人角色。
     *
     * @param loginId   登录标识
     * @param loginType 登录类型
     * @return 角色列表，非审批人为空
     */
    @Override
    public List<String> getRoleList(Object loginId, String loginType) {
        return APPROVERS.contains(String.valueOf(loginId)) ? List.of(APPROVER_ROLE) : List.of();
    }
}
