(ns wizard.ui.server
  (:require
   [clojure.java.io :as io]
   [clojure.string :as str]
   [clojure.edn :as edn]
   [clojure.pprint :refer [pprint]]
   [org.httpkit.server :as server]
   [wizard.config.core :as config]
   [hiccup2.core :as h]
   [ring.middleware.params :refer [wrap-params]]
   [ring.middleware.keyword-params :refer [wrap-keyword-params]]
   [ring.middleware.multipart-params :refer [wrap-multipart-params]]
   [sci.core :as sci])
  (:import
   [java.net ServerSocket]
   [java.net URLEncoder URLDecoder]
   [java.nio.charset StandardCharsets]))

(defn url-encode [s]
  (URLEncoder/encode (str s) StandardCharsets/UTF_8))

(defn url-decode [s]
  (URLDecoder/decode (str s) StandardCharsets/UTF_8))

(defonce state (atom {}))

(def head
  (h/html [:head
           [:link {:href "/css/main.css" :rel "stylesheet"}]
           [:script {:src "/js/codemirror.min.js"}]
           [:script {:src "/js/clojure.min.js"}]
           [:link {:href "/css/codemirror.min.css" :rel "stylesheet"}]
           [:script (h/raw
                     "document.addEventListener(\"DOMContentLoaded\", function () {
  document.querySelectorAll(\"textarea.query\").forEach(function (t) {
    var textArea = CodeMirror.fromTextArea(t, {mode: \"clojure\", matchBrackets: true, lineNumbers: true});
    textArea.setSize(500, 300);
  });
});")]]))


(defn- select-config-file
  ([]
   (select-config-file ""))
  ([errors]
   [:div {:class "flex flex-col items-center gap-2"}
    [:span {:class "text-red-500"} (url-decode errors)]
    [:form {:method "POST" :action "/upload-config" :class "flex flex-col items-center gap-2" :enctype "multipart/form-data"}
     [:h1 {:class "text-lg w-lg text-center"} "Upload configuration file"]
     [:input {:type "file" :name "config-file" :class "rounded-md w-sm bg-black text-white"}]
     [:input {:class "bg-blue-500 w-sm rounded-md" :type "submit" :value "Submit"}]
     [:span {:class "w-md text-center"} "OR"]]
    [:form {:action "/create-new-config"}
     [:input {:type "submit" :name "create-new" :value "Create new configuration" :class "rounded-md w-sm text-white bg-black border-2 border-solid"}]]]))

(defn- wrap-body [body]
  (if (and (map? body) (contains? body :status))
    body
    {:status 200
     :headers {"Content-Type" "text/html"}
     :body
     (str
      (h/html [:html head
               [:body
                [:div {:class ["flex" "flex-row" "gap-2"]}
                 [:div {:class ["flex" "flex-col" "gap-2" "justify-center" "h-screen"]}
                  [:a {:href "/" :class ["bg-black" "rounded-sm" "text-white"]} "Configuation Helper"]
                  [:a {:href "/trace" :class ["bg-black" "rounded-sm" "text-white"]} "Trace Viewer"]]
                 body]]]))}))

;; AI WRITTEN
(defn- format-query
  "Render a datalog query as readable multi-line text for the editor.
  Groups the vector on its top-level keywords (:find/:in/:where) and puts
  each :where clause on its own line. Round-trips through edn/read-string."
  [q]
  (str "["
       (->> q
            (reduce (fn [acc x]
                      (cond
                        (empty? acc)  [[x]]
                        (keyword? x)  (conj acc [x])
                        :else         (update acc (dec (count acc)) conj x)))
                    [])
            (map (fn [[k & xs]]
                   (str/join (if (= :where k) "\n  " " ")
                             (cons (pr-str k) (map pr-str xs)))))
            (str/join "\n "))
       "]"))

(defn- edit-config [config]
  (let [{:wizard/keys [workspace-dir circuit-ns-prefix target circuits]} config]
    [:form {:method "POST" :action "/update-config" :class ["flex" "flex-col" "gap-4" "items-center" "flex-wrap"]}
     [:h1 {:class ["text-lg"]} "Edit Configuration"]
     [:div {:class ["flex" "flex-row" "gap-2"]}
      [:input {:type "submit" :name "action" :value "Export" :class "rounded-md w-sm text-white bg-black border-2 border-solid"}]
      [:input {:type "submit" :name "action" :value "Generate Engine Code" :class "rounded-md w-sm text-white bg-black border-2 border-solid"}]]
     [:div
      [:span "Workspace Directory: "]
      [:input {:value workspace-dir :name "workspace-dir" :class ["border-solid" "border" "border-black" "w-lg" "box-border"]}]
      [:span {:title "This directory is where all circuit definitions and data are saved"} (h/raw "&nbsp; &#8505;")]]
     [:div
      [:span "Target: "]
      [:select {:name "target" :class ["border-solid" "border-black" "border"]}
       [:option {:value "clj"} "clojure"]
       [:option {:value "cljs" :selected (if (= target :cljs) "selected" "")} "clojurescript"]
       [:option {:value "cljc"} "clojure(script)"]]
      [:span {:title "Specifies whether the configuration should target clojure/clojurescript or both"} (h/raw "&nbsp; &#8505;")]]
     [:div
      [:span "Circuit(s) Namespace: "]
      [:input {:value circuit-ns-prefix :name "circuit-ns-prefix" :class ["border" "border-solid" "border-black" "w-md"]}]
      [:span {:title "Namespace for circuit definitions i.e. circuits will be in workspace-directory/[namespace]/..."} (h/raw "&nbsp; &#8505;")]]
     (into [:div {:class ["flex" "flex-col" "items-left" "gap-3"]} [:h1 {:class ["w-lg"]} "Circuit definitions"]]
           (comp
            (map (fn [[id {:wizard.circuit/keys [name query rules] storage :wizard.storage/type :as d}]]

                   [[:div {:class ["border" "flex" "flex-col" "gap-1"]}
                     [:div [:span "ID: "]
                      [:input {:value id :class ["border"]}]]
                     [:div
                      [:span {:class []} "Name: "]
                      [:input {:value name :class ["border"]}]]
                     [:div
                      [:span {:class []} "Query: "]
                      [:textArea {:class ["query" "border"]} (format-query query)]]]]))
            cat)
           circuits)]))

(defn- trace-viewer [trace]
  (if trace
    (let [tx-ids (-> trace keys sort)]
      (into
       [:div {:class ["flex" "flex-col" "gap-2"]}]
       (mapv
        (fn [tx-id]
          (let [{:keys [input-tx output-tx iterations]} (get trace tx-id)]
            [:details
             [:summary {:class ["cursor-pointer" "select-none" "w-md"]} (str "Transaction ID: " tx-id)]
             [:div {:class ["flex" "flex-row" "gap-2" "ml-6"]}
              [:span "Input datoms:"] [:textArea {:class ["query"]} (with-out-str (pprint input-tx))]
              [:span "Output datoms:"] [:textArea {:class ["query"]} (with-out-str (pprint output-tx))]]
             [:details {:class ["ml-6"]}
              [:summary {:class ["cursor-pointer" "select-none" "w-md" "px-2" "py-1"]} "Iterations:"]
              (into
               [:div {:class ["flex" "flex-col" "gap-2" "p-2"]}]
               (mapv (fn [{:keys [circuit-outputs processor-outputs]}]
                       (into
                        [:div {:class ["flex" "flex-col" "gap-2"]}]
                        (mapv (fn [[circuit-id output]]
                                [:details
                                 [:summary {:class ["cursor-pointer" "select-none" "px-2" "py-1"]}
                                  [:span {:class ["select-text"]} (str circuit-id " Output:")]]
                                 (into
                                  [:div {:class ["flex" "flex-col" "gap-1" "p-2"]}
                                   [:textArea {:class ["query"]} (with-out-str (pprint output))]]
                                  (map
                                   (fn [[processor output]]
                                     [:div {:class ["ml-6"]}
                                      [:span (str "Processor " processor ":")]
                                      [:textArea {:class ["query"]} (with-out-str (pprint output))]]))
                                  (get processor-outputs circuit-id))])
                              circuit-outputs)))
                     iterations))]]))
        tx-ids)))
    [:div {:class "flex flex-col items-center gap-2"}
     [:form {:method "POST" :action "/upload-trace" :class "flex flex-col items-center gap-2" :enctype "multipart/form-data"}
      [:h1 {:class "text-lg w-lg text-center"} "Upload trace file"]
      [:input {:type "file" :name "config-file" :class "rounded-md w-sm bg-black text-white"}]
      [:input {:class "bg-blue-500 w-sm rounded-md" :type "submit" :value "Submit"}]]]))

(defn- handle-config-req [req]
  (let [{:keys [errors]} (:params req)]
    (cond
      (or
       (str/ends-with? (:uri req) ".css")
       (str/ends-with? (:uri req) ".js"))
      {:status 200
       :headers {"Content-Type" (if (str/ends-with? (:uri req) ".css")
                                  "text/css"
                                  "text/javascript")}
       :body (slurp (io/resource
                     (str "wizard/ui/"
                          (subs (:uri req) 1))))}
      :else
      (wrap-body
       (case (:uri req)
         "/init-config" (do
                          (swap! state assoc :config {:wizard/workspace-dir "/tmp/wizard-workspace" :wizard/target :clj :wizard/circuit-ns-prefix 'wizard.circuits})
                          {:status 301
                           :headers {"Location" "/"}})
         "/" (select-config-file errors)
         "/trace" (trace-viewer nil)
         "/upload-trace" (if-let [temp-file (get-in req [:multipart-params "config-file" :tempfile])]
                           (try
                             (let [trace (edn/read-string (slurp temp-file))]
                               (trace-viewer trace))
                             (catch Exception ex
                               {:status 301
                                :headers {"Location" (str "/trace?errors=" (url-encode (.getMessage ex)))}}))
                           {:status 301
                            :headers {"Location" "/trace?errors=No+file+uploaded"}})
         "/upload-config" (if-let [temp-file (get-in req [:multipart-params "config-file" :tempfile])]
                            (try
                              (let [content (slurp temp-file)
                                    ctx (sci/init {})
                                    {:keys [ns]} (sci/eval-string+ ctx content)]
                                (if-let [conf (deref (sci/resolve ctx (symbol (str ns "/config"))))]
                                  (do
                                    (config/ensure-config-valid conf)
                                    (edit-config conf)
                                    #_{:status 301
                                       :headers {"location" "/"}})
                                  {:status 301
                                   :headers {"location" (str "/?errors=" (url-encode "no config var found"))}}))
                              (catch Exception ex
                                {:status 301
                                 :headers {"location" (str "/?errors=" (url-encode (.getMessage ex)))}}))
                            {:status 301
                             :headers {"location" "/?errors=Please+select+a+file"}}))))))

(defonce running-server (atom nil))


(defn start-server
  [& args]
  (when @running-server
    (@running-server))
  (let [port (with-open [socket (ServerSocket. 0)]
               (.getLocalPort socket))]
    (println (str "Running server on port " port))
    (reset! running-server
            (server/run-server
             (-> #'handle-config-req
                 wrap-keyword-params
                 wrap-params
                 wrap-multipart-params)
             {:ip "127.0.0.1" :port port}))))
