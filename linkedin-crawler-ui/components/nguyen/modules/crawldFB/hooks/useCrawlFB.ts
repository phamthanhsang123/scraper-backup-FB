import { useRef, useState } from "react";
import { toast } from "sonner";
import { CrawlFb_form } from "../schemas/crawlFb_schemas";
import { CrawlFBRequest, GroupSummaryType } from "../types/crawlFB_type";

type CrawlWsResult = {
    status?: string;
    message?: string;
    data?: GroupSummaryType[];
};

const hasCrawlData = (response: CrawlWsResult) => {
    return Array.isArray(response.data) && response.data.length > 0;
};

export const useCrawlFB = () => {
    const [isLoading, setIsLoading] = useState<boolean>(false);
    const [loadingMsg, setLoadingMsg] = useState<string>("Đang kết nối đến máy chủ...");
    const [result, setResult] = useState<GroupSummaryType[] | null>();

    const wsRef = useRef<WebSocket | null>(null);

    const buildWsUrl = (baseUrl: string, email: string) => {
        let wsUrl = "";

        if (baseUrl.startsWith("http")) {
            wsUrl = baseUrl.replace(/^http/, "ws");
        } else {
            const protocol = window.location.protocol === "https:" ? "wss:" : "ws:";
            wsUrl = `${protocol}//${window.location.host}${baseUrl}`;
        }

        return `${wsUrl}/api/v1/ws/CrawlFbForFE/${encodeURIComponent(email)}`;
    };

    const runCrawlWs = (
        baseUrl: string,
        email: string,
        payload: CrawlFBRequest,
        sourceLabel: "primary" | "backup",
    ): Promise<CrawlWsResult> => {
        return new Promise((resolve, reject) => {
            if (!baseUrl) {
                reject(new Error(`${sourceLabel} API URL chưa được cấu hình.`));
                return;
            }

            const ws = new WebSocket(buildWsUrl(baseUrl, email));
            wsRef.current = ws;

            let finished = false;

            ws.onopen = () => {
                ws.send(JSON.stringify(payload));
            };

            ws.onmessage = (event) => {
                try {
                    const response = JSON.parse(event.data) as CrawlWsResult;
                    console.log(`WS ${sourceLabel} Response:`, response);

                    if (response.status === "queued" || response.status === "processing") {
                        setLoadingMsg(response.message || "Đang xử lý...");
                        toast.info(response.message || "Đang xử lý...", { id: "ws-status" });
                        return;
                    }

                    if (response.status === "success") {
                        finished = true;
                        ws.close();
                        resolve(response);
                        return;
                    }

                    if (response.status === "error" || response.status === "fail") {
                        finished = true;
                        ws.close();
                        reject(new Error(response.message || "Lỗi trích xuất dữ liệu từ server."));
                    }
                } catch (error) {
                    finished = true;
                    ws.close();
                    reject(error);
                }
            };

            ws.onerror = () => {
                finished = true;
                reject(new Error("Mất kết nối WebSocket với máy chủ."));
            };

            ws.onclose = () => {
                if (!finished) {
                    reject(new Error("WebSocket đã đóng trước khi crawl hoàn tất."));
                }
            };
        });
    };

    const submitCrawlData = async (data: CrawlFb_form) => {
        const emailId = data.isDefaultAccount ? `default_user_${Date.now()}` : (data.userName || "anonymous");

        setIsLoading(true);
        setLoadingMsg("Đang kết nối đến máy chủ...");
        setResult(null);

        const payload: CrawlFBRequest = {
            groups: data.rows,
            tkFB: {
                useName: data.isDefaultAccount ? "" : data.userName,
                password: data.isDefaultAccount ? "" : data.password,
            },
        };

        const primaryBaseUrl = process.env.NEXT_PUBLIC_API_FACEBOOK_BASE_URL || process.env.NEXT_PUBLIC_API_BASE_URL || "";
        const backupBaseUrl = process.env.NEXT_PUBLIC_API_FACEBOOK_BACKUP_BASE_URL || "";

        try {
            const primaryResponse = await runCrawlWs(primaryBaseUrl, emailId, payload, "primary");

            if (hasCrawlData(primaryResponse)) {
                setResult(primaryResponse.data || []);
                toast.success("Crawl thành công!", { id: "ws-status" });
                return;
            }

            throw new Error("Crawler chính hoàn tất nhưng không có dữ liệu.");
        } catch (primaryError) {
            console.warn("Primary Facebook crawler failed, switching to backup:", primaryError);

            if (!backupBaseUrl) {
                setResult([]);
                toast.error("Crawler chính lỗi/rỗng dữ liệu và chưa cấu hình API backup.", { id: "ws-status" });
                return;
            }

            setLoadingMsg("Crawler chính không có dữ liệu, đang chạy Apify backup...");
            toast.info("Crawler chính không có dữ liệu, đang chạy Apify backup...", { id: "ws-status" });

            try {
                const backupResponse = await runCrawlWs(backupBaseUrl, emailId, payload, "backup");

                if (hasCrawlData(backupResponse)) {
                    setResult(backupResponse.data || []);
                    toast.success("Crawl backup thành công!", { id: "ws-status" });
                } else {
                    setResult([]);
                    toast.info("Crawl hoàn tất nhưng không tìm thấy dữ liệu mới.", { id: "ws-status" });
                }
            } catch (backupError) {
                console.error("Backup Facebook crawler failed:", backupError);
                setResult([]);
                toast.error("Cả crawler chính và backup đều không lấy được dữ liệu.", { id: "ws-status" });
            }
        } finally {
            setIsLoading(false);
            wsRef.current = null;
        }
    };

    const cancelCrawl = () => {
        if (wsRef.current) {
            wsRef.current.close();
            wsRef.current = null;
            toast.error("Đã hủy quá trình cào dữ liệu!");
            setIsLoading(false);
        }
    };

    return {
        isLoading,
        loadingMsg,
        submitCrawlData,
        result,
        cancelCrawl,
    };
};
