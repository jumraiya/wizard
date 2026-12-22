(ns wizard.circuit.rocksdb-storage-test
  (:require [clojure.test :refer [deftest is]]
            [wizard.core :as w]
            [wizard.circuit.core :as circ]
            [matcher-combinators.test]
            [wizard.circuit-test-cases :as test-cases])
  (:import (java.nio.file Files)
           (java.io File)))

(defn- temp-dir ^File []
  (let [f (.toFile (Files/createTempDirectory "rocksdb-circuit-test" (make-array java.nio.file.attribute.FileAttribute 0)))]
    (.deleteOnExit f)
    (.getAbsolutePath f)))

(deftest run-cases
  (doseq [{:keys [query rules data case]} test-cases/test-cases]
    (println (str "Testing " case))
    (let [circuit (w/create-circuit {:id case
                                     :directory (temp-dir)
                                     :query query
                                     :rules rules
                                     :storage-type :wizard.storage/rocksdb})]
      (reduce
         (fn [circuit {:keys [tx output]}]
           (let [res (circ/transact circuit tx)]
             (when output
               (is (= res output)))
             circuit))
         circuit
         data))))
