package com.dojao.core.rpc;

/**
 * Arrow Flight 控制面 action 类型常量（Master 查询入口）。
 *
 * <p>客户端（dojao-jdbc / 测试 Client）与 Master（{@code MasterQueryFlightProducer}）
 * 通过 {@code doAction(EXECUTE_QUERY, QueryRequest bytes)} 提交 SQL。</p>
 *
 * @author jiaxin
 * @version 1.0
 * @date 2026/8/24
 */
public final class FlightActions {

    /** Client submits SQL query, Master returns results（请求体 = QueryRequest，响应体 = QueryResponse）。 */
    public static final String EXECUTE_QUERY = "execute_query";

    /**
     * 客户端取消一条仍在执行的查询（请求体 = queryId 的 UTF-8 文本，响应体 = "OK" / "NOT_FOUND"）。
     *
     * <p>Flight 的 doAction 返回阻塞迭代器、没有中途取消 API —— 客户端读累了 / 提前关闭结果集时，
     * 不取消就只能靠「后台抽干所有剩余块」解除 Master 端 {@code listener.onNext} 的背压，
     * 大结果集代价极高。本 action 让 Master 主动停拉上游、立即收尾。</p>
     */
    public static final String CANCEL_QUERY = "cancel_query";

    private FlightActions() {
    }
}
